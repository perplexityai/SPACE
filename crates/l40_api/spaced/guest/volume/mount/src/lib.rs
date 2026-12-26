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
//! unmount names a volume, the attachment that put it in the slot and the run
//! of the VM, and the guest asks the host through [`SlotHost`] what runs and
//! what the slot holds before it changes anything. The call is taken only
//! when the answer is that run, that volume and that attachment. The
//! answer also says whether the volume may be mounted or is leaving: a mount
//! is taken only of a volume that may be mounted, an unmount of both.
//!
//! The guest notes two things. One is the last unmount of each slot that it
//! answered "done": the volume and the attachment it named. A mount
//! that names them is refused, whatever the host says, so a mount that comes
//! after the unmount of its own attachment mounts nothing. The other is the
//! attachment of each mount that the guest had to undo. A mount that names
//! one is refused, and a new attachment is needed; an unmount that names one
//! is taken, since an undo can leave a mount behind. The notes are in
//! memory: they are gone when the agent starts again, and from then on only
//! the answer of the host keeps such a mount out.
//!
//! The mount at the base of a slot says which disk the slot has. The guest
//! makes it before the first path of a volume and takes it off after the
//! last. A mount table that shows a disk of a slot at a path and at no base
//! is one that another changed: a call whose device is not at the base of its
//! slot is then refused, since the bases do not say which volume is which.
//!
//! Every system call goes through [`VolumeSystem`], so the rules in
//! [`Volumes`] run in tests against a fake, without root.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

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
    /// The kernel's number of the mount. No two mounts of one table share
    /// it, so it says which mount a path leads into, also when two rows are
    /// alike.
    pub id: u64,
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

    /// The place of a mount by now: the parent directory of the path, held
    /// open, and the id of the mount that the last name of the path leads
    /// into from that directory. The parent is found without following a
    /// symbolic link. `None` when the path has no parent directory by now,
    /// or no directory at its last name.
    fn mount_place(&self, path: &Path) -> io::Result<Option<(Self::Folder, u64)>>;

    /// Unmounts what is mounted at `name` in the held directory. The name
    /// is looked up in that directory and not along a path, so a change of
    /// the names above it cannot lead the call to another place. It never
    /// detaches a busy mount.
    fn unmount(&self, parent: &Self::Folder, name: &OsStr) -> Result<(), UnmountError>;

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
    let index = usize::try_from(slot).ok()?;
    slot_disks(disks, root)?.get(index).copied()
}

/// The disk of each slot, slot 0 first: the virtio disks after the root disk
/// along the bus. `None` as [`slot_disk`] says.
fn slot_disks(disks: &[VirtioDisk], root: DeviceNumber) -> Option<Vec<&VirtioDisk>> {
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
    let after_root = ordered.iter().skip_while(|(_, disk)| disk.number != root);
    let mut after_root = after_root.map(|(_, disk)| *disk);
    after_root.next()?;
    Some(after_root.collect())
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
    /// guest found the slot's device; before that it is `None`. A refusal
    /// gives `None` also when the device is not at the base of its slot and
    /// the mount table shows a sign of another disk: another mount at that
    /// base, the device at the base of another slot, a disk of a slot at a
    /// path and at no base, or a virtio disk that the bus does not give
    /// now. The volume of the call may then be mounted from another disk,
    /// and the mounts of the device say nothing of it.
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

/// What the host says when it is asked about a slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotAnswer {
    /// The VM that runs in the sandbox now. Never empty.
    pub vm_run_id: String,
    /// `None` is a slot that holds no volume.
    pub content: Option<SlotContent>,
}

/// What the host holds in a slot: a volume, the attachment that put it there,
/// and whether the volume may be mounted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SlotContent {
    pub volume_id: String,
    pub attachment_id: String,
    pub state: SlotState,
}

/// The host did not say what a slot holds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NoAnswer;

/// The host of the guest, asked what a slot holds.
pub trait SlotHost: Send + Sync {
    /// What runs, and what the slot holds now.
    /// `left` is what is left of the time of the call: the host is not
    /// waited for longer than that. `None` is a call with no time.
    fn slot(&self, slot: u32, left: Option<Duration>) -> Result<SlotAnswer, NoAnswer>;
}

/// The clock that the time of a call is counted on.
trait Clock: Send + Sync {
    fn now(&self) -> Instant {
        Instant::now()
    }

    /// Waits at `freed` until a lock is given back, for `time` at most.
    fn wait_at<'a>(
        &self,
        freed: &Condvar,
        held: MutexGuard<'a, BTreeSet<u32>>,
        time: Duration,
    ) -> MutexGuard<'a, BTreeSet<u32>> {
        freed
            .wait_timeout(held, time)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }
}

struct SystemClock;

impl Clock for SystemClock {}

/// How long a check, a mount or an unmount may wait for its turn, from the
/// moment the guest took the call.
#[derive(Clone, Copy)]
struct WaitLimit<'a> {
    clock: &'a dyn Clock,
    from: Instant,
    time: Duration,
}

impl<'a> WaitLimit<'a> {
    /// The limit of a call that starts now. `None` is a caller that set no
    /// time: its call waits with no limit.
    fn from_now(clock: &'a dyn Clock, time: Option<Duration>) -> Option<Self> {
        time.map(|time| Self {
            clock,
            from: clock.now(),
            time,
        })
    }

    /// What is left of the time: zero when it has ended.
    fn left(self) -> Duration {
        let elapsed = self.clock.now().saturating_duration_since(self.from);
        self.time.saturating_sub(elapsed)
    }
}

/// The key of the one lock of the guest as a whole.
const GUEST: u32 = 0;

/// One lock for each key that has a call in progress. A key with no call
/// takes no room, so a caller cannot grow the guest with slot numbers.
#[derive(Default)]
struct Locks {
    held: Mutex<BTreeSet<u32>>,
    freed: Condvar,
}

impl Locks {
    /// Waits for the call in progress of the key, then holds the key until
    /// the answer is dropped.
    fn hold(&self, key: u32) -> Lock<'_> {
        // The set guards no other data, so a panic of another call leaves
        // nothing to distrust.
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        while !held.insert(key) {
            held = self
                .freed
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
        Lock { locks: self, key }
    }

    /// As [`Self::hold`], for a call that may wait only as long as `limit`
    /// says. `None` is a call whose time ended first: it holds nothing. A
    /// call whose time has ended does not take a key that is free either, so
    /// it starts nothing late.
    fn hold_within(&self, key: u32, limit: Option<WaitLimit<'_>>) -> Option<Lock<'_>> {
        let Some(limit) = limit else {
            return Some(self.hold(key));
        };
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            let left = limit.left();
            if left.is_zero() {
                return None;
            }
            if held.insert(key) {
                return Some(Lock { locks: self, key });
            }
            held = limit.clock.wait_at(&self.freed, held, left);
        }
    }
}

struct Lock<'a> {
    locks: &'a Locks,
    key: u32,
}

impl Drop for Lock<'_> {
    fn drop(&mut self) {
        self.locks
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.key);
        self.locks.freed.notify_all();
    }
}

/// Asks the host what the slot holds. The call is taken only when the host
/// names the VM run, the volume and the attachment the call names. The answer
/// is the state of that volume; an unmount is taken in each state, a mount is
/// not.
fn taken(
    slot: u32,
    claim: &VolumeClaim,
    host: &dyn SlotHost,
    left: Option<Duration>,
) -> Result<SlotState, VolumeError> {
    let answer = host.slot(slot, left).map_err(|NoAnswer| {
        VolumeError::new(
            VolumeFailure::SlotUnconfirmed,
            "the host did not say what the slot holds; send the call again",
        )
    })?;
    if answer.vm_run_id != claim.vm_run_id() {
        return Err(VolumeError::new(
            VolumeFailure::WrongVm,
            "the call names another VM than the one that runs",
        ));
    }
    match answer.content {
        Some(content)
            if content.volume_id == claim.volume_id()
                && content.attachment_id == claim.attachment_id() =>
        {
            Ok(content.state)
        }
        _ => Err(VolumeError::new(
            VolumeFailure::SlotMismatch,
            "the slot does not hold the volume and attachment of the call",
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

/// What the guest notes an attachment by. The run of the VM is not part of it:
/// a guest that goes on from a snapshot of its memory keeps its notes under a
/// new run, and an attachment id is never used for a second attachment.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Attachment {
    volume_id: String,
    attachment_id: String,
}

impl Attachment {
    fn of(claim: &VolumeClaim) -> Self {
        Self {
            volume_id: claim.volume_id().to_owned(),
            attachment_id: claim.attachment_id().to_owned(),
        }
    }
}

/// The volume mounts of one guest. One mount or unmount changes the guest at
/// a time, and one call of a slot asks the host at a time.
pub struct Volumes<S> {
    system: S,
    slots: Locks,
    serial: Locks,
    /// The attachment of the last unmount of each slot that was answered "done".
    /// It is read and written under the lock of the slot. An unmount is done
    /// only for a slot that has a disk, so the notes are no more than the
    /// disks.
    unmounted: Mutex<BTreeMap<u32, Attachment>>,
    /// The slot and the attachment of each mount this guest had to undo. A note
    /// is kept until the agent ends, one for each such mount.
    ended: Mutex<BTreeSet<(u32, Attachment)>>,
    clock: Arc<dyn Clock>,
    /// For each slot, the attachment of an unmount that found the slot's device,
    /// and no other, at the base, and that device. It is kept for the repeat
    /// of a call that failed later, when its base may be gone. A mount drops
    /// it before its first act on the mounts.
    at_base: Mutex<BTreeMap<u32, (Attachment, DeviceNumber)>>,
}

impl<S: VolumeSystem> Volumes<S> {
    pub fn new(system: S) -> Self {
        Self {
            system,
            slots: Locks::default(),
            serial: Locks::default(),
            unmounted: Mutex::new(BTreeMap::new()),
            ended: Mutex::new(BTreeSet::new()),
            clock: Arc::new(SystemClock),
            at_base: Mutex::new(BTreeMap::new()),
        }
    }

    /// Answers for each path what a mount answers before it looks at a disk,
    /// and changes nothing in the guest.
    ///
    /// It needs no disk, so a caller can ask before the guest has one: a path
    /// that is refused here would be refused by the mount too. A path that
    /// holds a mount is refused whatever is mounted there, since the check
    /// names no slot.
    ///
    /// A request can say how long the call may wait for its turn, as a
    /// mount request does. A check whose time ends before its turn fails
    /// with [`VolumeFailure::DeadlineExceeded`] and has read nothing of the
    /// guest's mounts and paths. A check that reads them is not cut.
    pub fn check(&self, request: &VolumeMountCheck) -> Result<(), VolumeError> {
        self.check_at_turn(request, || Ok(()))
    }

    /// [`Self::check`], with `first` run after the check had its turn and
    /// before it reads the guest. It runs with no lock held, so one that
    /// does not end stops no other call, and the check then waits for its
    /// turn again. A check whose time ends before its first turn does not
    /// run it.
    pub fn check_at_turn<E: From<VolumeError>>(
        &self,
        request: &VolumeMountCheck,
        first: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        for_writing(request.places())?;
        let limit = WaitLimit::from_now(self.clock.as_ref(), request.time_left());
        // A check waits for a mount in progress, so it never answers for a
        // path between the making of its directory and the bind.
        let turn = |message: &'static str| {
            self.serial
                .hold_within(GUEST, limit)
                .ok_or_else(|| VolumeError::new(VolumeFailure::DeadlineExceeded, message))
        };
        drop(turn(
            "the time of the check ended before its turn; it read nothing",
        )?);
        first()?;
        let _serial = turn("the time of the check ended before it read the mounts of the guest")?;
        Ok(self.read_places(request)?)
    }

    /// What a check reads of the guest, in its turn.
    fn read_places(&self, request: &VolumeMountCheck) -> Result<(), VolumeError> {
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

    /// Mounts the slot's disk and shows it at each path of the request. A
    /// success shows it at all of them. A failure can leave it at some: a
    /// mount that cannot be taken off again, as one that is in use, stays.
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
    /// disk of that slot's volume, and the call is refused. A device that
    /// is not at the base of its slot is not mounted either while the table
    /// shows a virtio disk that the bus does not give now: such a mount
    /// stayed when its disk left the bus, and it can show the volume of the
    /// call. A refusal changes nothing in the guest. A failure after the
    /// device was mounted takes the mounts of the device off again and asks
    /// whether something in the guest still holds the device open, as an
    /// unmount does. A mount that cannot be taken off, as one that is in
    /// use, stays, and the mount at the base stays with it: the undo is then
    /// not complete. [`MountError::aftermath`] says whether both ended well
    /// and whether a path showed the device.
    ///
    /// The call removes a directory only inside the volume, only one it made
    /// itself, only when it is empty and only before its first bind. A
    /// directory it made for a path of the request stays.
    ///
    /// Before all of that the call asks `host` what the slot holds, under the
    /// lock of the slot. A call the host does not confirm, a call that names
    /// another VM run, volume or attachment than the host does, and a call
    /// for a volume that is leaving the slot read nothing and change nothing in the guest.
    /// So a mount that waited for the lock, or that comes late, mounts
    /// nothing once the host has made the slot "leaving". A call that names
    /// the volume and attachment of the last unmount of the slot that this
    /// guest answered "done" is refused the same way, also when the host
    /// says that the volume may be mounted: a mount after that unmount needs
    /// a new attachment id. So does a mount after one that this guest had to
    /// undo: the attachment of that one is refused with
    /// [`VolumeFailure::AttachmentEnded`].
    ///
    /// A request can say how long the call may wait for its turn. The time
    /// runs from the start of the call, through the wait for the call in
    /// progress of the slot, the answer of the host and the wait for the
    /// call that changes the guest. The host is not waited for past that
    /// time. A call whose time ends before it has
    /// its turn fails with [`VolumeFailure::DeadlineExceeded`], and has
    /// read nothing of the guest and changed nothing. A call that has its
    /// turn is not cut: it runs to its end, also past that time, and
    /// answers what it did, so a mount that ends late is still a success.
    pub fn mount(&self, request: &VolumeMount, host: &dyn SlotHost) -> Result<(), MountError> {
        let unknown = |error| MountError {
            error,
            aftermath: VolumeMountAftermath {
                path_bound: None,
                undo_complete: None,
            },
        };
        for_writing(request.places()).map_err(unknown)?;
        let limit = WaitLimit::from_now(self.clock.as_ref(), request.time_left());
        let out_of_time = || {
            unknown(VolumeError::new(
                VolumeFailure::DeadlineExceeded,
                "the time of the mount ended before its turn; it mounted nothing",
            ))
        };
        let slot = request.slot();
        // Held to the end of the call: a newer call of the slot asks the host
        // only after this one is done.
        let _slot = self
            .slots
            .hold_within(slot, limit)
            .ok_or_else(out_of_time)?;
        let answer = taken(slot, request.claim(), host, limit.map(WaitLimit::left));
        // The host was asked for no longer than the time of the call.
        if answer.is_err() && limit.is_some_and(|limit| limit.left().is_zero()) {
            return Err(out_of_time());
        }
        if answer.map_err(unknown)? == SlotState::Leaving {
            return Err(unknown(VolumeError::new(
                VolumeFailure::SlotLeaving,
                "the volume is leaving the slot",
            )));
        }
        let attachment = Attachment::of(request.claim());
        if self.ended().contains(&(slot, attachment.clone())) {
            return Err(unknown(VolumeError::new(
                VolumeFailure::AttachmentEnded,
                "the guest undid a mount of this attachment; a mount needs a new attachment id",
            )));
        }
        if self.unmounted().get(&slot) == Some(&attachment) {
            return Err(unknown(VolumeError::new(
                VolumeFailure::SlotLeaving,
                UNMOUNTED_ALREADY,
            )));
        }
        // From here the call has its turn and its time limit ends: a mount
        // that was cut half way would leave what an unmount has to find.
        let _serial = self
            .serial
            .hold_within(GUEST, limit)
            .ok_or_else(out_of_time)?;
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
            .map(|(disk, of_slots, on_bus)| {
                let facts = Facts::read(&mounts, disk.number, &base);
                (facts, disk, of_slots, on_bus)
            });
        // The mounts of the device are the facts of the volume of the call
        // only when the device is the disk of that volume. The base of the
        // slot says so. For a device that is not at it, the table must show
        // no sign that another disk carries the volume.
        let found = device.as_ref().ok();
        let known = found.and_then(|(facts, disk, of_slots, on_bus)| {
            let another_disk = !facts.base_mounted
                && (top_mount(&mounts, &base).is_some()
                    || at_base_of_another_slot(&mounts, disk.number, slot)
                    || without_a_base(&mounts, of_slots)
                    || off_the_bus(&mounts, disk.number, on_bus));
            (!another_disk).then_some(*facts)
        });
        let volume = device.and_then(|(facts, disk, of_slots, on_bus)| {
            Ok((
                facts,
                self.with_filesystem(disk, request)?,
                of_slots,
                on_bus,
            ))
        });
        // Until this call mounts the device, the answer of a failure is what
        // the mount table showed of the device when the call began, or
        // neither fact.
        let as_found = move |error| MountError {
            error,
            aftermath: VolumeMountAftermath {
                path_bound: known.map(|facts| facts.path_bound),
                undo_complete: known.map(|facts| !facts.mounted),
            },
        };

        let ours = volume.as_ref().ok().map(|(_, disk, ..)| disk.number);
        let targets = self
            .test_targets(request.places(), &mounts, ours, slot)
            .map_err(as_found)?;
        let (mut facts, disk, of_slots, on_bus) = volume.map_err(as_found)?;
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
        if !facts.base_mounted && without_a_base(&mounts, &of_slots) {
            // The device is not at the base of the slot, so nothing says
            // that it is the disk of the slot's volume, and the table shows
            // that the bases do not name every volume in the guest.
            return Err(as_found(VolumeError::new(
                VolumeFailure::MountFailed,
                WITHOUT_A_BASE,
            )));
        }
        if !facts.base_mounted && off_the_bus(&mounts, disk.number, &on_bus) {
            // A disk left the bus and a mount of it stayed. Nothing says
            // which volume that mount shows: it can be the volume of this
            // call, on the disk the slot had before.
            return Err(as_found(VolumeError::new(
                VolumeFailure::MountFailed,
                OFF_THE_BUS,
            )));
        }
        // Every test passed. From here the call changes the guest.
        let held = self
            .hold_targets(request.places(), targets, slot)
            .map_err(as_found)?;
        if !facts.base_mounted {
            self.mount_base(&disk, slot).map_err(as_found)?;
        }

        // The binds change the mounts, and so does the undo of a failure.
        self.at_base().remove(&slot);
        // From here a failure takes the mounts of the device off again, but
        // for each that cannot be taken off.
        let Err(error) = self.bind_all(&disk, &base, &held, &mut facts, slot) else {
            return Ok(());
        };
        // Before the undo, so that no end of it lets the attachment back in.
        self.ended().insert((slot, attachment));
        let undone = self.release(&disk, slot, None, &mut false);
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
        // The first act on the mounts, also when the call answers an error.
        self.at_base().remove(&slot);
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
        // Each path is confirmed as the repeat of the call tests it: by its
        // row of the table, and by the mount that the path leads into. A
        // mount that another made on a directory above the path right after
        // the bind leaves the row and hides the volume.
        for (place, _) in held {
            let path = Path::new(place.path().expose());
            let shown = top_mount(&bound, path)
                .filter(|mount| shows(mount, disk.number, &shown_root(place)));
            let Some(mount) = shown else {
                return Err(unconfirmed());
            };
            if !self.leads_into(path, mount, slot)? {
                return Err(unconfirmed());
            }
        }
        Ok(())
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

    /// Takes every mount of the device off, the last made first, and the
    /// mount at the base of the slot after each other. It is `Ok` only when
    /// the mount table then shows no mount of the device. A mount under a
    /// mount of another device, a busy mount, a mount that is not at its
    /// path any more and a mount that cannot be unmounted stay. The other
    /// paths are still taken off; the mount at the base stays with each
    /// mount that stays.
    ///
    /// `alone_at_base` is set when the base of the slot shows the device, and
    /// no other device, before the first unmount: also in a call that fails
    /// after that.
    ///
    /// Nothing is taken off when the table does not show that the device is
    /// the disk of the slot's volume. The device is at the base of another
    /// slot. Or it is not at the base of this slot, and the base holds a
    /// mount, or a disk of a slot is at a path and at no base. The undo of a
    /// mount takes off what its own call mounted, so it gives no disks of
    /// the slots and does not ask what the bases show.
    fn unmount_device(
        &self,
        device: DeviceNumber,
        slot: u32,
        of_slots: Option<&[DeviceNumber]>,
        alone_at_base: &mut bool,
    ) -> Result<(), VolumeError> {
        let unread = |error: io::Error| unread_at_unmount(slot, &error);
        let mounts = self.system.mounts().map_err(unread)?;
        let base = base_path(slot);
        let mut at_base = mounts.iter().filter(|mount| mount.path == base).peekable();
        let base_is_used = at_base.peek().is_some();
        let at_own_base = at_base.any(|mount| mount.device == device);
        *alone_at_base = at_own_base
            && mounts
                .iter()
                .all(|mount| mount.path != base || mount.device == device);
        let refusal = match of_slots {
            _ if at_base_of_another_slot(&mounts, device, slot) => Some(OF_ANOTHER_SLOT),
            Some(_) if at_own_base => None,
            Some(_) if base_is_used => Some("the base of the slot shows another device"),
            Some(of_slots) if without_a_base(&mounts, of_slots) => Some(WITHOUT_A_BASE),
            _ => None,
        };
        if let Some(message) = refusal {
            tracing::warn!(slot, "{message}; no mount is taken off");
            return Err(VolumeError::new(VolumeFailure::UnmountFailed, message));
        }
        // The mount at the base says which disk the slot has, for each call
        // that comes later. So it goes after each other mount of the device,
        // and only when none of them stayed: a repeat that finds another
        // disk on the bus then meets the base and is refused above.
        let of_the_volume = |at_base: bool| {
            let base = &base;
            let rows = mounts.iter().enumerate().rev();
            rows.filter(move |(_, mount)| {
                mount.device == device && (mount.path == *base) == at_base
            })
        };
        let mut in_use = false;
        let mut stayed = false;
        for (index, mount) in of_the_volume(false).chain(of_the_volume(true)) {
            if stayed && mount.path == base {
                tracing::warn!(
                    slot,
                    "a mount of the volume stays, so the base of the slot stays"
                );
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
                stayed = true;
                continue;
            }
            match self.take_off(mount) {
                Ok(()) => {}
                Err(UnmountError::Busy) => {
                    tracing::warn!(slot, "a mount of the volume is in use and stays");
                    in_use = true;
                    stayed = true;
                }
                Err(UnmountError::Other(error)) => {
                    tracing::warn!(slot, %error, "a mount of the volume could not be unmounted");
                    stayed = true;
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

    /// Takes one mount of the table off, and no other mount.
    ///
    /// The table names a mount by a path, and a workload can change the
    /// names above a mount between the read of the table and the unmount
    /// call. A call by the path could then take off a mount of another
    /// device. So the guest holds the parent directory of the path, asks
    /// the kernel which mount the last name leads into from there, and
    /// unmounts that name in the held directory only when it is the mount
    /// of the row. A place that shows another mount is left as it is, and
    /// the mount of the row stays where the names took it.
    fn take_off(&self, mount: &MountEntry) -> Result<(), UnmountError> {
        let place = self
            .system
            .mount_place(&mount.path)
            .map_err(UnmountError::Other)?;
        let (Some(name), Some((parent, id))) = (mount.path.file_name(), place) else {
            return Err(UnmountError::Other(io::Error::other(
                "the path of the mount leads to no directory now",
            )));
        };
        if id != mount.id {
            return Err(UnmountError::Other(io::Error::other(
                "the path of the mount leads to another mount now",
            )));
        }
        self.system.unmount(&parent, name)
    }

    /// Takes the volume of the slot out of the guest: every mount of the
    /// slot's device, each path before the base.
    ///
    /// The call has two ends. "All off": the mount table shows no mount of
    /// the device and an exclusive open of the device passes. Only then the
    /// call succeeds, so a repeat succeeds and changes nothing, and so does
    /// each call after it. "Held" is each other end: the call fails, and a
    /// mount that is in use or something that holds the device open may be
    /// left. The other paths of the volume are still taken off, the mount at
    /// the base of the slot stays as long as a path of the volume is left,
    /// the volume stays in the guest, and a repeat takes off what is left. A
    /// mount of another device is never touched.
    ///
    /// The device of the slot is the disk that the bus gives for the slot
    /// now; the host does not name it. So the call reads the mount table
    /// before its first unmount. When the table shows that device at the
    /// base of another slot, or shows a mount at the base of this slot and
    /// none of that device there, the bus gives this slot a disk that is not
    /// the disk of its volume: the call is refused and changes nothing. It
    /// is refused as well when that device is not at the base of this slot
    /// and the table shows a disk of a slot at a path and at no base. The
    /// guest makes no such table, so another took a base off, and what is
    /// left does not say which mounts are of this slot's volume. That
    /// refusal stays until the table changes.
    ///
    /// A mount stays in the table when its disk leaves the bus, and the bus
    /// can then give the slot another disk. So a call whose base does not
    /// show the slot's device, and no other device, is not "all off" while
    /// the table shows a virtio disk that the bus does not give now: that
    /// mount can show the volume of the call. The call takes off the mounts
    /// of the slot's device as above, then notes nothing and answers
    /// [`VolumeFailure::UnmountUnknown`]. Nothing in this crate takes the
    /// other mount off. The repeat of a call that
    /// ended "all off" still succeeds: the guest noted its attachment. So does
    /// the repeat of a call that found the slot's device alone at the base
    /// and then failed, while the bus gives the slot that device: the guest
    /// keeps both until a mount of the slot changes the guest, or restarts.
    ///
    /// Before all of that the call asks `host` what the slot holds, as a
    /// mount does. A call that is not taken leaves every mount as it is. An
    /// unmount is taken also of a volume that is leaving the slot, so its
    /// repeat is taken too.
    ///
    /// A call that ends "all off" notes its volume and attachment for the slot.
    /// From then on a mount that names them is refused.
    ///
    /// A request can say how long the call may wait for its turn, as a
    /// mount request does: the time runs through the same waits. An unmount
    /// whose time ends before its turn fails with
    /// [`VolumeFailure::DeadlineExceeded`], and has read nothing of the
    /// guest and taken nothing off. An unmount that has its turn is not cut:
    /// it runs to its end, also past that time, and answers what it did.
    pub fn unmount(&self, request: &VolumeUnmount, host: &dyn SlotHost) -> Result<(), VolumeError> {
        let limit = WaitLimit::from_now(self.clock.as_ref(), request.time_left());
        let out_of_time = || {
            VolumeError::new(
                VolumeFailure::DeadlineExceeded,
                "the time of the unmount ended before its turn; it took nothing off",
            )
        };
        let slot = request.slot();
        let _slot = self
            .slots
            .hold_within(slot, limit)
            .ok_or_else(out_of_time)?;
        // Taken in each state of the volume.
        let answer = taken(slot, request.claim(), host, limit.map(WaitLimit::left));
        // The host was asked for no longer than the time of the call.
        if answer.is_err() && limit.is_some_and(|limit| limit.left().is_zero()) {
            return Err(out_of_time());
        }
        answer?;
        let _serial = self
            .serial
            .hold_within(GUEST, limit)
            .ok_or_else(out_of_time)?;
        let (disk, of_slots, on_bus) = self.disk(slot, VolumeFailure::UnmountFailed)?;
        let attachment = Attachment::of(request.claim());
        let done_before = self.unmounted().get(&slot) == Some(&attachment);
        let of_this_call = (attachment.clone(), disk.number);
        let seen_before = self.at_base().get(&slot) == Some(&of_this_call);
        let mut alone_at_base = false;
        let released = self.release(&disk, slot, Some(&of_slots), &mut alone_at_base);
        if alone_at_base {
            self.at_base().insert(slot, of_this_call);
        }
        released?;
        if !alone_at_base && !seen_before && !done_before {
            self.refuse_beside_a_left_mount(disk.number, &on_bus, slot)?;
        }
        self.unmounted().insert(slot, attachment);
        Ok(())
    }

    /// Refuses to end an unmount "all off" while the table shows a mount
    /// that a disk off the bus left behind.
    fn refuse_beside_a_left_mount(
        &self,
        device: DeviceNumber,
        on_bus: &[DeviceNumber],
        slot: u32,
    ) -> Result<(), VolumeError> {
        let mounts = self
            .system
            .mounts()
            .map_err(|error| unread_at_unmount(slot, &error))?;
        if off_the_bus(&mounts, device, on_bus) {
            tracing::warn!(slot, "{OFF_THE_BUS}; the unmount is not done");
            return Err(VolumeError::new(VolumeFailure::UnmountUnknown, OFF_THE_BUS));
        }
        Ok(())
    }

    fn unmounted(&self) -> MutexGuard<'_, BTreeMap<u32, Attachment>> {
        // A panic of another call cannot leave a note half written.
        self.unmounted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn ended(&self) -> MutexGuard<'_, BTreeSet<(u32, Attachment)>> {
        // A panic of another call cannot leave a note half written.
        self.ended.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn at_base(&self) -> MutexGuard<'_, BTreeMap<u32, (Attachment, DeviceNumber)>> {
        // A panic of another call cannot leave a note half written.
        self.at_base.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes every mount of the device off and asks whether the guest still
    /// holds the device. An unmount and the undo of a failed mount are done
    /// only when both are so: a device that something holds open with no
    /// mount of it is still a way to the disk. `of_slots` is as
    /// [`Self::unmount_device`] takes it, and so is `alone_at_base`.
    fn release(
        &self,
        disk: &VirtioDisk,
        slot: u32,
        of_slots: Option<&[DeviceNumber]>,
        alone_at_base: &mut bool,
    ) -> Result<(), VolumeError> {
        self.unmount_device(disk.number, slot, of_slots, alone_at_base)?;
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

    /// The disk of the slot, the device of each slot's disk and the device
    /// of each virtio disk, as the bus gives them now.
    fn disk(
        &self,
        slot: u32,
        failure: VolumeFailure,
    ) -> Result<(VirtioDisk, Vec<DeviceNumber>, Vec<DeviceNumber>), VolumeError> {
        let read = |error: io::Error| {
            let message = "the block devices could not be read";
            tracing::warn!(slot, %error, "{message}");
            VolumeError::new(failure, message)
        };
        let disks = self.system.virtio_disks().map_err(read)?;
        let root = self.system.root_disk().map_err(read)?;
        let of_slots = slot_disks(&disks, root).unwrap_or_default();
        let disk = usize::try_from(slot)
            .ok()
            .and_then(|index| of_slots.get(index).copied())
            .ok_or_else(|| {
                VolumeError::new(
                    VolumeFailure::DeviceNotFound,
                    "the slot has no block device in this guest",
                )
            })?;
        let numbers = of_slots.iter().map(|disk| disk.number).collect();
        let on_bus = disks.iter().map(|disk| disk.number).collect();
        Ok((disk.clone(), numbers, on_bus))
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

/// The refusal of a mount that names the attachment of the last unmount of its
/// slot that was answered "done".
const UNMOUNTED_ALREADY: &str =
    "the guest unmounted the volume of this attachment; a mount needs a new attachment id";

/// The refusal of a call whose device is not at the base of its slot, in a
/// guest where the bases do not name every mounted disk of a slot.
const WITHOUT_A_BASE: &str = "a disk of a slot is mounted with no mount at a base";

/// A read of the mount table that failed in an unmount.
fn unread_at_unmount(slot: u32, error: &io::Error) -> VolumeError {
    let message = "the mount table could not be read";
    tracing::warn!(slot, %error, "{message}; the unmount is not done");
    VolumeError::new(VolumeFailure::UnmountFailed, message)
}

/// Whether the mount table shows the disk of a slot at a path and at the base
/// of no slot.
fn without_a_base(mounts: &[MountEntry], of_slots: &[DeviceNumber]) -> bool {
    let bases = Some(Path::new(BASES_FOLDER));
    of_slots.iter().any(|disk| {
        let mut of_disk = mounts
            .iter()
            .filter(|mount| mount.device == *disk)
            .peekable();
        of_disk.peek().is_some() && of_disk.all(|mount| mount.path.parent() != bases)
    })
}

/// The refusal of a mount, and of an unmount that would end "all off", in a
/// guest where a disk left the bus and a mount of it stayed.
const OFF_THE_BUS: &str = "a disk that the bus does not give now is still mounted";

/// The minor numbers the kernel gives each virtio disk: its own, then one
/// for each of its first 15 partitions.
const MINORS_OF_A_VIRTIO_DISK: u32 = 16;

/// Whether the mount table shows a virtio disk, or a partition of one, that
/// the bus does not give now. A mount stays in the table when its disk
/// leaves the bus. The virtio disks share the major number of `device`.
fn off_the_bus(mounts: &[MountEntry], device: DeviceNumber, on_bus: &[DeviceNumber]) -> bool {
    let given = |number: DeviceNumber| {
        let minor = number.minor - number.minor % MINORS_OF_A_VIRTIO_DISK;
        on_bus.contains(&DeviceNumber { minor, ..number })
    };
    mounts
        .iter()
        .any(|mount| mount.device.major == device.major && !given(mount.device))
}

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
