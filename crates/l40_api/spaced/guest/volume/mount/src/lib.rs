//! Mounts and unmounts the volume of a disk slot at paths of the guest.
//!
//! The node gives each volume to the guest as a virtio block device and names
//! it by its slot index alone. [`slot_disk`] is the one place that turns the
//! index into a device. A device is mounted only when it carries the file
//! system the request names. The guest never makes a file system. A caller
//! can check the mount paths first, before the guest has the disk.
//!
//! The device is mounted once, at a base that only the user of the agent can
//! reach ([`base_path`]). Each path of a request then shows the root of the
//! volume, or one directory inside it, by a bind of that directory.
//!
//! The guest keeps no record of what a slot holds. Each mount and each
//! unmount names a volume and a counter value, and the guest asks the host
//! through [`SlotHost`] what the slot holds before it changes anything. The
//! call is taken only when the answer is that volume and that counter. The
//! answer also says whether the volume may be mounted or is leaving: a mount
//! is taken only of a volume that may be mounted, an unmount of both.
//!
//! Every system call goes through [`VolumeSystem`], so the rules in
//! [`Volumes`] run in tests against a fake, without root.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, PoisonError};

use pplx_space_spaced_guest_protocol::{
    VolumeAccess, VolumeClaim, VolumeFailure, VolumeMount, VolumeMountAftermath, VolumeMountCheck,
    VolumeMountPlace, VolumeUnmount,
};
use uuid::Uuid;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(test)]
mod tests;

#[cfg(target_os = "linux")]
pub use linux::LinuxSystem;

/// A block device by its kernel number.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct DeviceNumber {
    pub major: u32,
    pub minor: u32,
}

/// A virtio block device of the guest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VirtioDisk {
    /// Kernel name of the disk, `vdb` for example. It names the device node
    /// and never picks a slot.
    pub name: String,
    pub number: DeviceNumber,
    /// Name of the bus device the disk hangs on, `virtio-mmio.1` or
    /// `0000:00:04.0` for example.
    pub bus_device: String,
}

/// The directory that holds the base of each slot. Only the user of the agent
/// can enter it, so the workload has no way to a volume but the paths of a
/// mount request.
pub const BASES_FOLDER: &str = "/run/space-volumes";

/// Where the device of a slot is mounted: a directory named by the slot
/// inside [`BASES_FOLDER`].
pub fn base_path(slot: u32) -> PathBuf {
    Path::new(BASES_FOLDER).join(slot.to_string())
}

/// One row of the guest's mount table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MountEntry {
    pub path: PathBuf,
    pub device: DeviceNumber,
    /// The directory of the file system that the mount shows, `/` for all of
    /// it.
    pub root: PathBuf,
    pub read_only: bool,
}

/// What is at a path, found without following a symbolic link. An empty
/// directory is held open.
#[derive(Debug)]
pub enum Found<Folder> {
    Absent,
    /// The path, or a part of it, is a file, a symbolic link or anything else
    /// that is not a directory.
    NotFolder,
    Empty(Folder),
    Used,
}

#[derive(Debug)]
pub enum UnmountError {
    /// The mount is in use and stays mounted.
    Busy,
    Other(io::Error),
}

/// The system calls a volume mount needs.
///
/// There is no call that makes a file system, and none that removes a
/// directory outside a volume.
pub trait VolumeSystem: Send + Sync {
    /// A directory held open. A mount or a bind on it lands on that
    /// directory, whatever its name leads to by then.
    type Folder;

    fn virtio_disks(&self) -> io::Result<Vec<VirtioDisk>>;

    /// The disk that holds the guest's root file system.
    fn root_disk(&self) -> io::Result<DeviceNumber>;

    /// UUID of the ext file system on the disk; `None` when it carries none.
    fn filesystem(&self, disk: &VirtioDisk) -> io::Result<Option<Uuid>>;

    /// The mount table, in the order the mounts were made.
    fn mounts(&self) -> io::Result<Vec<MountEntry>>;

    /// The row of the mount table for the mount that the path leads into
    /// now, found without following a symbolic link. A mount that a later
    /// mount covers, at its own path or at a directory above it, keeps its
    /// row in the table and is not the answer. `None` when nothing is at the
    /// path, or when the table has no row for that mount.
    fn mount_at(&self, path: &Path) -> io::Result<Option<MountEntry>>;

    /// What is at the path. It changes nothing.
    fn find_folder(&self, path: &Path) -> io::Result<Found<Self::Folder>>;

    /// Makes the directory and each missing parent, then answers as
    /// [`find_folder`](Self::find_folder) does. A directory it made stays,
    /// also on an error.
    fn make_folder(&self, path: &Path) -> io::Result<Found<Self::Folder>>;

    /// Holds the directory `name` inside `parent`. Each is made if missing,
    /// for the user of the agent alone. A `parent` that another user owns or
    /// can enter is an error.
    fn private_folder(&self, parent: &Path, name: &str) -> io::Result<Self::Folder>;

    /// Mounts the disk on the held directory, for writing.
    fn mount(&self, disk: &VirtioDisk, onto: &Self::Folder) -> io::Result<()>;

    /// Holds the root directory of the disk's file system, mounted at the
    /// path.
    fn mounted_root(&self, disk: &VirtioDisk, path: &Path) -> io::Result<Self::Folder>;

    /// Holds the directory at `subpath` below the held root of a volume,
    /// found without following a symbolic link; `None` when the subpath, or a
    /// part of it, is not a directory. A missing directory is made with the
    /// owner of the root, and its subpath is added to `made`, the outermost
    /// first, also when the call then fails.
    fn folder_below(
        &self,
        root: &Self::Folder,
        subpath: &Path,
        made: &mut Vec<PathBuf>,
    ) -> io::Result<Option<Self::Folder>>;

    /// Removes the directory at `subpath` below the held root, and only an
    /// empty directory.
    fn remove_below(&self, root: &Self::Folder, subpath: &Path) -> io::Result<()>;

    /// Makes the held target show the held source.
    fn bind(&self, source: &Self::Folder, onto: &Self::Folder) -> io::Result<()>;

    /// Unmounts what is mounted at the path. It never detaches a busy mount.
    fn unmount(&self, path: &Path) -> Result<(), UnmountError>;

    /// Whether an exclusive open of the disk's node passes: the kernel has
    /// no mount of the disk and no exclusive holder. A process that holds
    /// the disk by a plain open is not seen. It changes nothing.
    fn device_free(&self, disk: &VirtioDisk) -> io::Result<bool>;
}

/// The disk of a slot: the virtio disk `slot` places after the root disk,
/// counted along the bus.
///
/// The order is the position of each disk's bus device, never the `vdX`
/// name. `None` when the root is not one of the disks, when the slot is past
/// the last disk, or when the bus devices give no order: a name of an unknown
/// form, two kinds of bus, or two disks at one position.
pub fn slot_disk(disks: &[VirtioDisk], root: DeviceNumber, slot: u32) -> Option<&VirtioDisk> {
    let mut ordered = disks
        .iter()
        .map(|disk| Some((bus_position(&disk.bus_device)?, disk)))
        .collect::<Option<Vec<_>>>()?;
    ordered.sort_by_key(|(position, _)| *position);
    let unordered = ordered
        .iter()
        .zip(ordered.iter().skip(1))
        .any(|((before, _), (after, _))| before.kind != after.kind || before == after);
    if unordered {
        return None;
    }
    let root_index = ordered.iter().position(|(_, disk)| disk.number == root)?;
    let index = root_index
        .checked_add(1)?
        .checked_add(usize::try_from(slot).ok()?)?;
    ordered.get(index).map(|(_, disk)| *disk)
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum BusKind {
    /// `virtio-mmio.<index>`: a device the kernel command line names.
    MmioCommandLine,
    /// `<address>.virtio_mmio`: a device of the device tree.
    MmioDeviceTree,
    /// `LNRO0005:<instance>`: a device of the ACPI tables.
    MmioAcpi,
    /// `<domain>:<bus>:<device>.<function>`.
    Pci,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct BusPosition {
    kind: BusKind,
    index: u64,
}

fn bus_position(bus_device: &str) -> Option<BusPosition> {
    if let Some(index) = bus_device.strip_prefix("virtio-mmio.") {
        return Some(BusPosition {
            kind: BusKind::MmioCommandLine,
            index: number(index, 10)?,
        });
    }
    if let Some(address) = bus_device.strip_suffix(".virtio_mmio") {
        return Some(BusPosition {
            kind: BusKind::MmioDeviceTree,
            index: number(address, 16)?,
        });
    }
    if let Some(instance) = bus_device.strip_prefix("LNRO0005:") {
        return Some(BusPosition {
            kind: BusKind::MmioAcpi,
            index: number(instance, 16)?,
        });
    }
    let (domain, rest) = bus_device.split_once(':')?;
    let (bus, rest) = rest.split_once(':')?;
    let (device, function) = rest.split_once('.')?;
    let (domain, bus) = (number(domain, 16)?, number(bus, 16)?);
    let (device, function) = (number(device, 16)?, number(function, 16)?);
    if domain > 0xffff || bus > 0xff || device > 0x1f || function > 0x7 {
        return None;
    }
    Some(BusPosition {
        kind: BusKind::Pci,
        index: (domain << 16) | (bus << 8) | (device << 3) | function,
    })
}

/// Digits only: `from_str_radix` alone would also take a sign.
fn number(text: &str, radix: u32) -> Option<u64> {
    if text.is_empty() || !text.chars().all(|character| character.is_digit(radix)) {
        return None;
    }
    u64::from_str_radix(text, radix).ok()
}

/// Why a mount or an unmount was refused or failed. The message is for people
/// and holds no guest path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VolumeError {
    failure: VolumeFailure,
    message: &'static str,
}

impl VolumeError {
    fn new(failure: VolumeFailure, message: &'static str) -> Self {
        Self { failure, message }
    }

    pub fn failure(&self) -> VolumeFailure {
        self.failure
    }

    pub fn message(&self) -> &'static str {
        self.message
    }
}

/// A mount that was refused or failed: why, and what the guest knows about
/// the slot's device after the call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MountError {
    error: VolumeError,
    aftermath: VolumeMountAftermath,
}

impl MountError {
    pub fn failure(&self) -> VolumeFailure {
        self.error.failure
    }

    pub fn message(&self) -> &'static str {
        self.error.message
    }

    /// The two facts of the failure. Each is known from the point where the
    /// guest found the slot's device; before that it is `None`.
    ///
    /// `path_bound` says that a path outside the base showed the device, at
    /// the start of the call or after it. It is a flag that the call sets
    /// before its first bind and never clears, not a reading of the mount
    /// table after the undo. `undo_complete` says that the guest holds no
    /// mount of the device now. After an undo it also says that nothing in
    /// the guest holds the device open, as a done unmount does.
    pub fn aftermath(&self) -> VolumeMountAftermath {
        self.aftermath
    }
}

/// Whether the host lets the volume of a slot be mounted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SlotState {
    Mountable,
    /// The host is taking the volume out of the slot. It says so before it
    /// sends the unmount, so a mount that comes after is not taken.
    Leaving,
}

/// What the host holds in a slot: a volume, the counter value it was put
/// there with, and whether the volume may be mounted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotContent {
    pub volume_id: String,
    pub counter: u64,
    pub state: SlotState,
}

/// The host did not say what a slot holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NoAnswer;

/// The host of the guest, asked what a slot holds.
pub trait SlotHost: Send + Sync {
    /// What the slot holds now. `Ok(None)` is a slot that holds no volume.
    fn slot(&self, slot: u32) -> Result<Option<SlotContent>, NoAnswer>;
}

/// One lock for each slot that has a call in progress. A slot with no call
/// takes no room, so a caller cannot grow the guest with slot numbers.
#[derive(Default)]
struct SlotLocks {
    held: Mutex<BTreeSet<u32>>,
    freed: Condvar,
}

impl SlotLocks {
    /// Waits for the call in progress of the slot, then holds the slot until
    /// the answer is dropped.
    fn hold(&self, slot: u32) -> SlotLock<'_> {
        // The set guards no other data, so a panic of another call leaves
        // nothing to distrust.
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        while !held.insert(slot) {
            held = self
                .freed
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
        SlotLock { locks: self, slot }
    }
}

struct SlotLock<'a> {
    locks: &'a SlotLocks,
    slot: u32,
}

impl Drop for SlotLock<'_> {
    fn drop(&mut self) {
        self.locks
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.slot);
        self.locks.freed.notify_all();
    }
}

/// Asks the host what the slot holds. The call is taken only when that is the
/// volume and the counter value the call names. The answer is the state of
/// that volume; an unmount is taken in each state, a mount is not.
fn taken(slot: u32, claim: &VolumeClaim, host: &dyn SlotHost) -> Result<SlotState, VolumeError> {
    match host.slot(slot) {
        Ok(Some(content))
            if content.volume_id == claim.volume_id() && content.counter == claim.counter() =>
        {
            Ok(content.state)
        }
        Ok(_) => Err(VolumeError::new(
            VolumeFailure::SlotMismatch,
            "the slot does not hold the volume and counter of the call",
        )),
        Err(NoAnswer) => Err(VolumeError::new(
            VolumeFailure::SlotUnconfirmed,
            "the host did not say what the slot holds; send the call again",
        )),
    }
}

/// What a mount call knows about the mounts of the slot's device.
#[derive(Clone, Copy)]
struct Facts {
    /// A path outside the base shows the device, or a bind was started.
    path_bound: bool,
    /// The mount table had a mount of the device when the call began.
    mounted: bool,
    /// The top mount at the base is the device, whole and for writing.
    base_mounted: bool,
}

impl Facts {
    fn read(mounts: &[MountEntry], device: DeviceNumber, base: &Path) -> Self {
        let of_device = || mounts.iter().filter(|mount| mount.device == device);
        Self {
            path_bound: of_device().any(|mount| mount.path != base),
            mounted: of_device().next().is_some(),
            base_mounted: top_mount(mounts, base)
                .is_some_and(|mount| shows(mount, device, Path::new("/"))),
        }
    }
}

/// A target of a mount request after its test.
enum Target<Folder> {
    /// The path shows the right directory of the device already.
    Bound,
    Missing,
    Held(Folder),
}

/// The volume mounts of one guest. One mount or unmount changes the guest at
/// a time, and one call of a slot asks the host at a time.
pub struct Volumes<S> {
    system: S,
    slots: SlotLocks,
    serial: Mutex<()>,
}

impl<S: VolumeSystem> Volumes<S> {
    pub fn new(system: S) -> Self {
        Self {
            system,
            slots: SlotLocks::default(),
            serial: Mutex::new(()),
        }
    }

    /// Answers for each path what a mount answers before it looks at a disk,
    /// and changes nothing in the guest.
    ///
    /// It needs no disk, so a caller can ask before the guest has one: a path
    /// that is refused here would be refused by the mount too. A path that
    /// holds a mount is refused whatever is mounted there, since the check
    /// names no slot.
    pub fn check(&self, request: &VolumeMountCheck) -> Result<(), VolumeError> {
        for_writing(request.places())?;
        // A check waits for a mount in progress, so it never answers for a
        // path between the making of its directory and the bind.
        let _serial = self.serial.lock().unwrap_or_else(PoisonError::into_inner);
        let unread = |message: &'static str| {
            move |error: io::Error| {
                tracing::warn!(%error, "{message}");
                VolumeError::new(VolumeFailure::MountFailed, message)
            }
        };

        let mounts = self
            .system
            .mounts()
            .map_err(unread("the mount table could not be read"))?;
        for place in request.places() {
            let path = Path::new(place.path().expose());
            if top_mount(&mounts, path).is_some() {
                return Err(mount_point());
            }
            let found = self
                .system
                .find_folder(path)
                .map_err(unread("the mount path could not be read"))?;
            usable(found)?;
        }
        Ok(())
    }

    /// Mounts the slot's disk and shows it at each path of the request, all
    /// of them or none.
    ///
    /// The order: each path is found without following a link, tested, made
    /// if missing and held open; the device is mounted once, at the base of
    /// the slot; each subpath is found below the base, made if missing and
    /// held open; each held source is bound onto its held path, in the order
    /// of the request.
    ///
    /// A path that shows the right directory of the device already is left
    /// as it is, so the same mount again is a success that mounts nothing.
    /// The paths of a volume are made by one call: when a path outside the
    /// base shows the device already, a request with a path that does not
    /// show it is refused. So a mount that stopped before its first bind is
    /// finished by its repeat, and one that stopped after it is not. The
    /// device of the slot is the disk that the bus gives for the slot now:
    /// when the mount table shows it at the base of another slot, it is the
    /// disk of that slot's volume, and the call is refused. A
    /// refusal changes nothing in the guest. A failure after the device was
    /// mounted takes every mount of the device off again and asks whether
    /// something in the guest still holds the device open, as an unmount
    /// does; [`MountError::aftermath`] says whether both ended well and
    /// whether a path showed the device.
    ///
    /// The call removes a directory only inside the volume, only one it made
    /// itself, only when it is empty and only before its first bind. A
    /// directory it made for a path of the request stays.
    ///
    /// Before all of that the call asks `host` what the slot holds, under the
    /// lock of the slot. A call the host does not confirm, a call that names
    /// another volume or counter than the slot holds, and a call for a volume
    /// that is leaving the slot read nothing and change nothing in the guest.
    /// So a mount that waited for the lock, or that comes late, mounts
    /// nothing once the host has made the slot "leaving".
    pub fn mount(&self, request: &VolumeMount, host: &dyn SlotHost) -> Result<(), MountError> {
        let unknown = |error| MountError {
            error,
            aftermath: VolumeMountAftermath {
                path_bound: None,
                undo_complete: None,
            },
        };
        for_writing(request.places()).map_err(unknown)?;
        let slot = request.slot();
        // Held to the end of the call: a newer call of the slot asks the host
        // only after this one is done.
        let _slot = self.slots.hold(slot);
        if taken(slot, request.claim(), host).map_err(unknown)? == SlotState::Leaving {
            return Err(unknown(VolumeError::new(
                VolumeFailure::SlotLeaving,
                "the volume is leaving the slot",
            )));
        }
        // The lock guards no data, so a panic of another call leaves nothing
        // to distrust.
        let _serial = self.serial.lock().unwrap_or_else(PoisonError::into_inner);
        let base = base_path(slot);

        let mounts = self
            .system
            .mounts()
            .map_err(|error| failed("the mount table could not be read", slot, &error))
            .map_err(unknown)?;
        // The device is looked for first and its failure is answered last: a
        // path that is refused stays the answer, and the answer can say what
        // the mount table shows of the device.
        let device = self
            .disk(slot, VolumeFailure::MountFailed)
            .map(|disk| (Facts::read(&mounts, disk.number, &base), disk));
        let known = device.as_ref().ok().map(|(facts, _)| *facts);
        let volume =
            device.and_then(|(facts, disk)| Ok((facts, self.with_filesystem(disk, request)?)));
        // Until this call mounts the device, the answer of a failure is what
        // the mount table showed when the call began.
        let as_found = move |error| MountError {
            error,
            aftermath: VolumeMountAftermath {
                path_bound: known.map(|facts| facts.path_bound),
                undo_complete: known.map(|facts| !facts.mounted),
            },
        };

        let ours = volume.as_ref().ok().map(|(_, disk)| disk.number);
        let targets = self
            .test_targets(request.places(), &mounts, ours, slot)
            .map_err(as_found)?;
        let (mut facts, disk) = volume.map_err(as_found)?;
        if at_base_of_another_slot(&mounts, disk.number, slot) {
            return Err(as_found(VolumeError::new(
                VolumeFailure::MountFailed,
                OF_ANOTHER_SLOT,
            )));
        }
        if targets.iter().all(|target| matches!(target, Target::Bound)) {
            return Ok(());
        }
        if facts.path_bound {
            // A second call for more paths would take the paths of the first
            // call off with its own if it failed after a bind.
            return Err(as_found(VolumeError::new(
                VolumeFailure::PathsMismatch,
                "the volume is mounted already, and a path of the request does not show it",
            )));
        }
        if !facts.base_mounted && top_mount(&mounts, &base).is_some() {
            return Err(as_found(VolumeError::new(
                VolumeFailure::MountFailed,
                "another mount is at the base of the slot",
            )));
        }
        // Every test passed. From here the call changes the guest.
        let held = self
            .hold_targets(request.places(), targets, slot)
            .map_err(as_found)?;
        if !facts.base_mounted {
            self.mount_base(&disk, slot).map_err(as_found)?;
        }

        // From here a failure takes every mount of the device off again.
        let Err(error) = self.bind_all(&disk, &base, &held, &mut facts, slot) else {
            return Ok(());
        };
        let undone = self.release(&disk, slot, true);
        if let Err(left) = &undone {
            tracing::warn!(
                slot,
                reason = left.message,
                "the undo of a failed mount is not complete"
            );
        }
        Err(MountError {
            error,
            aftermath: VolumeMountAftermath {
                path_bound: Some(facts.path_bound),
                undo_complete: Some(undone.is_ok()),
            },
        })
    }

    /// Step one of a mount, the part that changes nothing: what is at each
    /// path of the request.
    fn test_targets(
        &self,
        places: &[VolumeMountPlace],
        mounts: &[MountEntry],
        device: Option<DeviceNumber>,
        slot: u32,
    ) -> Result<Vec<Target<S::Folder>>, VolumeError> {
        let mut targets = Vec::with_capacity(places.len());
        for place in places {
            let path = Path::new(place.path().expose());
            let target = if let Some(occupant) = top_mount(mounts, path) {
                let ours = device.is_some_and(|device| shows(occupant, device, &shown_root(place)));
                // A later mount on a directory above the path leaves the row
                // in the table and hides its mount: the path then leads
                // somewhere else, and is not a path that shows the volume.
                if !ours || !self.leads_into(path, occupant, slot)? {
                    return Err(mount_point());
                }
                Target::Bound
            } else {
                let found = self
                    .system
                    .find_folder(path)
                    .map_err(|error| failed("the mount path could not be read", slot, &error))?;
                usable(found)?.map_or(Target::Missing, Target::Held)
            };
            targets.push(target);
        }
        Ok(targets)
    }

    /// Whether the path leads into that mount now.
    fn leads_into(&self, path: &Path, mount: &MountEntry, slot: u32) -> Result<bool, VolumeError> {
        let reached = self.system.mount_at(path).map_err(|error| {
            failed(
                "the mount at the mount path could not be read",
                slot,
                &error,
            )
        })?;
        Ok(reached.as_ref() == Some(mount))
    }

    /// The rest of step one, after every test passed: each missing path is
    /// made, and each path that is not bound yet is held open.
    fn hold_targets<'a>(
        &self,
        places: &'a [VolumeMountPlace],
        targets: Vec<Target<S::Folder>>,
        slot: u32,
    ) -> Result<Vec<(&'a VolumeMountPlace, S::Folder)>, VolumeError> {
        let mut held = Vec::with_capacity(targets.len());
        for (place, target) in places.iter().zip(targets) {
            let folder = match target {
                Target::Bound => continue,
                Target::Held(folder) => folder,
                Target::Missing => {
                    let made = self
                        .system
                        .make_folder(Path::new(place.path().expose()))
                        .map_err(|error| {
                            failed("the mount path could not be made", slot, &error)
                        })?;
                    let Found::Empty(folder) = made else {
                        return Err(VolumeError::new(
                            VolumeFailure::MountFailed,
                            "the mount path changed while the guest made it",
                        ));
                    };
                    folder
                }
            };
            held.push((place, folder));
        }
        Ok(held)
    }

    /// Step two of a mount: the device is mounted at the base of the slot.
    fn mount_base(&self, disk: &VirtioDisk, slot: u32) -> Result<(), VolumeError> {
        let folder = self
            .system
            .private_folder(Path::new(BASES_FOLDER), &slot.to_string())
            .map_err(|error| failed("the base of the slot could not be made", slot, &error))?;
        self.system
            .mount(disk, &folder)
            .map_err(|error| failed("the volume could not be mounted", slot, &error))
    }

    /// Steps three and four of a mount, after the mount at the base is
    /// confirmed: each source is held, then each bind is made and confirmed.
    ///
    /// Every directory of the volume that the call holds is let go before it
    /// returns, so that the caller can unmount the device.
    fn bind_all(
        &self,
        disk: &VirtioDisk,
        base: &Path,
        held: &[(&VolumeMountPlace, S::Folder)],
        facts: &mut Facts,
        slot: u32,
    ) -> Result<(), VolumeError> {
        let mounted = self.system.mounts().map_err(|error| {
            failed(
                "the mount table could not be read after the mount",
                slot,
                &error,
            )
        })?;
        let whole = Path::new("/");
        if !top_mount(&mounted, base).is_some_and(|mount| shows(mount, disk.number, whole)) {
            return Err(unconfirmed());
        }
        let root = self
            .system
            .mounted_root(disk, base)
            .map_err(|error| failed("the mounted volume could not be opened", slot, &error))?;

        let mut made = Vec::new();
        let sources = match self.hold_sources(&root, held, &mut made, slot) {
            Ok(sources) => sources,
            Err(error) => {
                // No bind was started, and no path showed the device before:
                // such a call is refused. So the directories this call made
                // in the volume go, the innermost first.
                for subpath in made.iter().rev() {
                    if let Err(error) = self.system.remove_below(&root, subpath) {
                        tracing::warn!(slot, %error, "a directory made in the volume stays");
                    }
                }
                return Err(error);
            }
        };

        // Set before the first bind call and never cleared: from here the
        // workload may have a way to the disk, whatever the undo does.
        facts.path_bound = true;
        for ((_, target), source) in held.iter().zip(&sources) {
            self.system
                .bind(source.as_ref().unwrap_or(&root), target)
                .map_err(|error| failed("a path could not be bound to the volume", slot, &error))?;
        }

        let bound = self.system.mounts().map_err(|error| {
            failed(
                "the mount table could not be read after the binds",
                slot,
                &error,
            )
        })?;
        let confirmed = held.iter().all(|(place, _)| {
            top_mount(&bound, Path::new(place.path().expose()))
                .is_some_and(|mount| shows(mount, disk.number, &shown_root(place)))
        });
        if confirmed {
            Ok(())
        } else {
            Err(unconfirmed())
        }
    }

    /// Step three of a mount: the directory of the volume that each path
    /// shows; `None` for the root.
    fn hold_sources(
        &self,
        root: &S::Folder,
        held: &[(&VolumeMountPlace, S::Folder)],
        made: &mut Vec<PathBuf>,
        slot: u32,
    ) -> Result<Vec<Option<S::Folder>>, VolumeError> {
        let mut sources = Vec::with_capacity(held.len());
        for (place, _) in held {
            let Some(subpath) = place.subpath() else {
                sources.push(None);
                continue;
            };
            let folder = self
                .system
                .folder_below(root, Path::new(subpath.expose()), made)
                .map_err(|error| failed("the subpath could not be read or made", slot, &error))?
                .ok_or_else(|| {
                    VolumeError::new(
                        VolumeFailure::SubpathNotDirectory,
                        "the subpath, or a part of it, is not a directory of the volume",
                    )
                })?;
            sources.push(Some(folder));
        }
        Ok(sources)
    }

    /// Takes every mount of the device off, the last made first, so each path
    /// before the base. It is `Ok` only when the mount table then shows no
    /// mount of the device. A mount under a mount of another device, a busy
    /// mount and a mount that cannot be unmounted stay, and the others are
    /// still taken off.
    ///
    /// Nothing is taken off when the table shows that the device is not the
    /// disk of the slot's volume: the device is at the base of another slot,
    /// or the base of this slot holds a mount and none of the device. The
    /// undo of a mount takes off what its own call mounted, so it does not
    /// ask what the base shows.
    fn unmount_device(
        &self,
        device: DeviceNumber,
        slot: u32,
        undo: bool,
    ) -> Result<(), VolumeError> {
        let unread = |error: io::Error| {
            let message = "the mount table could not be read";
            tracing::warn!(slot, %error, "{message}; the mounts of the volume stay");
            VolumeError::new(VolumeFailure::UnmountFailed, message)
        };
        let mounts = self.system.mounts().map_err(unread)?;
        let base = base_path(slot);
        let mut at_base = mounts.iter().filter(|mount| mount.path == base).peekable();
        let another_at_base =
            !undo && at_base.peek().is_some() && at_base.all(|mount| mount.device != device);
        let refusal = if at_base_of_another_slot(&mounts, device, slot) {
            Some(OF_ANOTHER_SLOT)
        } else {
            another_at_base.then_some("the base of the slot shows another device")
        };
        if let Some(message) = refusal {
            tracing::warn!(slot, "{message}; no mount is taken off");
            return Err(VolumeError::new(VolumeFailure::UnmountFailed, message));
        }
        let mut in_use = false;
        for (index, mount) in mounts.iter().enumerate().rev() {
            if mount.device != device {
                continue;
            }
            let covered = mounts
                .iter()
                .skip(index + 1)
                .any(|later| later.path == mount.path && later.device != device);
            if covered {
                tracing::warn!(
                    slot,
                    "a mount of the volume is under another mount and stays"
                );
                in_use = true;
                continue;
            }
            match self.system.unmount(&mount.path) {
                Ok(()) => {}
                Err(UnmountError::Busy) => {
                    tracing::warn!(slot, "a mount of the volume is in use and stays");
                    in_use = true;
                }
                Err(UnmountError::Other(error)) => {
                    tracing::warn!(slot, %error, "a mount of the volume could not be unmounted");
                }
            }
        }
        // The table decides, not the answers of the unmount calls.
        let left = self.system.mounts().map_err(unread)?;
        if !left.iter().any(|mount| mount.device == device) {
            return Ok(());
        }
        Err(if in_use {
            VolumeError::new(
                VolumeFailure::UnmountBusy,
                "a mount of the volume is in use or under another mount",
            )
        } else {
            VolumeError::new(
                VolumeFailure::UnmountFailed,
                "a mount of the volume could not be unmounted",
            )
        })
    }

    /// Takes the volume of the slot out of the guest: every mount of the
    /// slot's device, each path before the base.
    ///
    /// The call has two ends. "All off": the mount table shows no mount of
    /// the device and an exclusive open of the device passes. Only then the
    /// call succeeds, so a repeat succeeds and changes nothing, and so does
    /// each call after it. "Held" is each other end: the call fails, and a
    /// mount that is in use or something that holds the device open may be
    /// left. The other mounts of the device are still taken off, the volume
    /// stays in the guest, and a repeat takes off what is left. A mount of
    /// another device is never touched.
    ///
    /// The device of the slot is the disk that the bus gives for the slot
    /// now; the host does not name it. So the call reads the mount table
    /// before its first unmount. When the table shows that device at the
    /// base of another slot, or shows a mount at the base of this slot and
    /// none of that device there, the bus gives this slot a disk that is not
    /// the disk of its volume: the call is refused and changes nothing.
    ///
    /// Before all of that the call asks `host` what the slot holds, as a
    /// mount does. A call that is not taken leaves every mount as it is. An
    /// unmount is taken also of a volume that is leaving the slot, so its
    /// repeat is taken too.
    pub fn unmount(&self, request: &VolumeUnmount, host: &dyn SlotHost) -> Result<(), VolumeError> {
        let slot = request.slot();
        let _slot = self.slots.hold(slot);
        // Taken in each state of the volume.
        taken(slot, request.claim(), host)?;
        let _serial = self.serial.lock().unwrap_or_else(PoisonError::into_inner);
        let disk = self.disk(slot, VolumeFailure::UnmountFailed)?;
        self.release(&disk, slot, false)
    }

    /// Takes every mount of the device off and asks whether the guest still
    /// holds the device. An unmount and the undo of a failed mount are done
    /// only when both are so: a device that something holds open with no
    /// mount of it is still a way to the disk.
    fn release(&self, disk: &VirtioDisk, slot: u32, undo: bool) -> Result<(), VolumeError> {
        self.unmount_device(disk.number, slot, undo)?;
        // No mount is left. The exclusive open says whether the kernel still
        // has a mount or an exclusive holder of the device.
        match self.system.device_free(disk) {
            Ok(true) => Ok(()),
            Ok(false) => Err(VolumeError::new(
                VolumeFailure::UnmountBusy,
                "the device of the slot is still in use",
            )),
            Err(error) => {
                let message = "the device of the slot could not be opened";
                tracing::warn!(slot, %error, "{message}");
                Err(VolumeError::new(VolumeFailure::UnmountFailed, message))
            }
        }
    }

    fn disk(&self, slot: u32, failure: VolumeFailure) -> Result<VirtioDisk, VolumeError> {
        let read = |error: io::Error| {
            let message = "the block devices could not be read";
            tracing::warn!(slot, %error, "{message}");
            VolumeError::new(failure, message)
        };
        let disks = self.system.virtio_disks().map_err(read)?;
        let root = self.system.root_disk().map_err(read)?;
        slot_disk(&disks, root, slot).cloned().ok_or_else(|| {
            VolumeError::new(
                VolumeFailure::DeviceNotFound,
                "the slot has no block device in this guest",
            )
        })
    }

    /// The disk, if it carries the file system the request names.
    fn with_filesystem(
        &self,
        disk: VirtioDisk,
        request: &VolumeMount,
    ) -> Result<VirtioDisk, VolumeError> {
        let found = self.system.filesystem(&disk).map_err(|error| {
            failed(
                "the slot's device could not be read",
                request.slot(),
                &error,
            )
        })?;
        if found != Some(request.filesystem()) {
            return Err(VolumeError::new(
                VolumeFailure::FilesystemMismatch,
                "the slot's device does not carry the expected file system",
            ));
        }
        Ok(disk)
    }
}

/// The refusal of a call whose device is the disk of another slot's volume.
const OF_ANOTHER_SLOT: &str = "the device of the slot is mounted for another slot";

/// Whether the mount table shows the device at the base of a slot that is
/// not `slot`.
fn at_base_of_another_slot(mounts: &[MountEntry], device: DeviceNumber, slot: u32) -> bool {
    let own = base_path(slot);
    let bases = Some(Path::new(BASES_FOLDER));
    mounts
        .iter()
        .any(|mount| mount.device == device && mount.path.parent() == bases && mount.path != own)
}

/// A later mount at a path covers an earlier one, so the last row counts.
fn top_mount<'a>(mounts: &'a [MountEntry], path: &Path) -> Option<&'a MountEntry> {
    mounts.iter().rfind(|mount| mount.path == path)
}

/// Whether the mount shows that directory of the device, for writing.
fn shows(mount: &MountEntry, device: DeviceNumber, root: &Path) -> bool {
    mount.device == device && mount.root == root && !mount.read_only
}

/// The directory of the volume that a place shows, as the mount table names
/// it.
fn shown_root(place: &VolumeMountPlace) -> PathBuf {
    let whole = PathBuf::from("/");
    match place.subpath() {
        None => whole,
        Some(subpath) => whole.join(subpath.expose()),
    }
}

/// This guest mounts a volume only for writing.
fn for_writing(places: &[VolumeMountPlace]) -> Result<(), VolumeError> {
    let writable = places
        .iter()
        .all(|place| place.access() == VolumeAccess::Write);
    if writable {
        Ok(())
    } else {
        Err(VolumeError::new(
            VolumeFailure::EntriesUnsupported,
            "this guest mounts a volume only for writing",
        ))
    }
}

fn mount_point() -> VolumeError {
    VolumeError::new(
        VolumeFailure::PathIsMountPoint,
        "another mount is at the mount path",
    )
}

/// A mount lands only where nothing is, or on an empty directory, which is
/// answered held.
fn usable<Folder>(found: Found<Folder>) -> Result<Option<Folder>, VolumeError> {
    match found {
        Found::NotFolder => Err(VolumeError::new(
            VolumeFailure::PathNotDirectory,
            "the mount path, or a part of it, is not a directory",
        )),
        Found::Used => Err(VolumeError::new(
            VolumeFailure::PathNotEmpty,
            "the mount path is a directory that is not empty",
        )),
        Found::Absent => Ok(None),
        Found::Empty(folder) => Ok(Some(folder)),
    }
}

fn unconfirmed() -> VolumeError {
    VolumeError::new(
        VolumeFailure::MountFailed,
        "the volume mount could not be confirmed",
    )
}

/// A step of a mount that failed in the system.
fn failed(message: &'static str, slot: u32, error: &io::Error) -> VolumeError {
    tracing::warn!(slot, %error, "{message}");
    VolumeError::new(VolumeFailure::MountFailed, message)
}
