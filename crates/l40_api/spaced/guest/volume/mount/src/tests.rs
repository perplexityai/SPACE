use std::collections::HashMap;
use std::ffi::OsStr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, MountVolumeRequest, UnmountVolumeRequest, VolumeAccess as WireAccess,
    VolumeMountEntry,
};
use pplx_space_spaced_guest_protocol::{
    validate_check_volume_mount, validate_mount_volume, validate_unmount_volume,
};

use super::*;

const PATH: &str = "/mnt/data";
const MODELS: &str = "/mnt/models";
const CACHE: &str = "/mnt/cache";
const BASE: &str = "/run/space-volumes/0";
const FIRST: &str = "0191d8c2-7b5a-7c11-9d3e-5a4b3c2d1e0f";
const SECOND: &str = "0191d8c2-7b5a-7c11-9d3e-5a4b3c2d1e10";
const VOLUME_ID: &str = "volume-a";
const VM_RUN_ID: &str = "88888888-0000-4000-8000-000000000001";
const NO_CHANGE: [Change; 0] = [];
const NO_MOUNT: [MountEntry; 0] = [];
const OTHER_DEVICE: DeviceNumber = DeviceNumber { major: 7, minor: 0 };

/// The id of an attachment of these tests, by its number.
fn attachment(number: u64) -> String {
    format!("55555555-0000-4000-8000-{number:012x}")
}

/// A call that changes the guest.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Change {
    MakeFolder(PathBuf),
    PrivateFolder(PathBuf),
    Mount {
        disk: String,
        onto: PathBuf,
    },
    /// A directory made inside the volume of the disk.
    MakeBelow {
        disk: String,
        subpath: PathBuf,
    },
    RemoveBelow {
        disk: String,
        subpath: PathBuf,
    },
    Bind {
        disk: String,
        /// The directory of the volume, as the mount table names it.
        shows: PathBuf,
        onto: PathBuf,
    },
    Unmount(PathBuf),
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Fault {
    Disks,
    Root,
    Filesystem,
    /// That read of the mount table fails, counted from 1.
    MountsRead(usize),
    /// The mount that a path leads into cannot be read.
    MountAt,
    FindFolder,
    MakeFolder,
    /// Another fills the directory while the guest makes it.
    MadeFolderIsUsed,
    PrivateFolder,
    Mount,
    MountLandsReadOnly,
    MountLandsNowhere,
    AnotherDeviceLands,
    MountedRoot,
    FolderBelow,
    /// The call makes the missing directories and then fails.
    FolderBelowAfterMaking,
    RemoveBelow,
    /// The bind onto that path fails.
    Bind(PathBuf),
    BindLandsNowhere,
    /// Right after a bind onto a path below that directory, another mounts
    /// a device on the directory.
    CoveredAfterBind(PathBuf),
    /// The place of a mount cannot be read.
    MountPlace,
    /// Right after that read of the mount table, counted from 1, a workload
    /// gives each of the two directories the name of the other.
    NamesChange {
        after_read: usize,
        one: PathBuf,
        other: PathBuf,
    },
    /// The mount at that path is in use.
    Busy(PathBuf),
    Unmount,
    /// Something in the guest holds the disk with no mount of it.
    DeviceHeld,
    /// The disk cannot be opened to ask whether it is free.
    DeviceOpen,
}

/// What is at a path of the guest outside a volume. A path the fake does not
/// know is absent, and its parents are there.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum At {
    File,
    Empty,
    Used,
}

/// What is at a subpath of a volume.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Inside {
    Folder,
    File,
}

/// An answer of the host for one slot.
type HostSays = Result<Option<SlotContent>, NoAnswer>;

#[derive(Default)]
struct State {
    disks: Vec<VirtioDisk>,
    root: Option<DeviceNumber>,
    filesystems: HashMap<String, Uuid>,
    mounts: Vec<MountEntry>,
    /// The mounts that were made, so each mount gets an id of its own.
    mounts_made: u64,
    paths: HashMap<PathBuf, At>,
    /// The directories and files of each volume, by the name of its disk.
    inside: HashMap<(String, PathBuf), Inside>,
    faults: Vec<Fault>,
    /// The agent dies right after that change, counted from 1.
    dies_after: Option<usize>,
    reads: usize,
    table_reads: usize,
    changes: Vec<Change>,
    /// What the host says a slot holds, for each slot a test names. Of every
    /// other slot it says [`VOLUME_ID`] of attachment 1, which is what the
    /// requests of these tests name.
    host_says: HashMap<u32, HostSays>,
    /// The VM the host says it runs; [`VM_RUN_ID`] unless a test names one.
    host_runs: Option<String>,
    /// The slots the host was asked about, in order.
    asks: Vec<u32>,
    /// The time the host was given with each question.
    asked_for: Vec<Option<Duration>>,
}

impl State {
    fn has(&self, fault: &Fault) -> bool {
        self.faults.contains(fault)
    }

    fn device(&self, disk: &str) -> DeviceNumber {
        self.disks
            .iter()
            .find(|candidate| candidate.name == disk)
            .map_or(OTHER_DEVICE, |disk| disk.number)
    }

    /// Adds a mount to the table, with an id that no mount had before.
    fn add_mount(&mut self, path: &Path, device: DeviceNumber, shows: &Path, read_only: bool) {
        self.mounts_made += 1;
        self.mounts.push(MountEntry {
            id: self.mounts_made,
            path: path.to_owned(),
            device,
            root: shows.to_owned(),
            read_only,
        });
    }

    /// Gives each of the two directories the name of the other, as a
    /// workload that owns their parent can. Each mount below one of them is
    /// then at a path below the other; the mounts themselves do not change.
    fn change_names(&mut self, one: &Path, other: &Path) {
        for mount in &mut self.mounts {
            if let Ok(below) = mount.path.strip_prefix(one) {
                mount.path = other.join(below);
            } else if let Ok(below) = mount.path.strip_prefix(other) {
                mount.path = one.join(below);
            }
        }
    }
}

/// A directory the guest holds open.
#[derive(Debug)]
enum Folder {
    Guest(PathBuf),
    /// A directory of a volume. While one is held, no mount of a volume can
    /// be unmounted.
    Volume {
        disk: String,
        subpath: PathBuf,
        _hold: Hold,
    },
}

#[derive(Debug)]
struct Hold(Arc<AtomicUsize>);

impl Drop for Hold {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The calls of one kind, mount or unmount, that have begun in the fake and
/// not ended.
#[derive(Default)]
struct MountCalls {
    /// A call waits inside the call until a test lets it go.
    held: bool,
    inside: usize,
    /// The most that were inside at one time.
    most_inside: usize,
}

/// A guest in memory that counts each call and fails the steps it is told to.
#[derive(Clone, Default)]
struct Fake {
    state: Arc<Mutex<State>>,
    held: Arc<AtomicUsize>,
    mount_calls: Arc<(Mutex<MountCalls>, Condvar)>,
    unmount_calls: Arc<(Mutex<MountCalls>, Condvar)>,
}

/// Counts a call of the fake in, and waits inside it while a test holds the
/// calls of its kind.
fn pass(calls: &(Mutex<MountCalls>, Condvar)) {
    let mut inside = calls.0.lock().unwrap_or_else(PoisonError::into_inner);
    inside.inside += 1;
    inside.most_inside = inside.most_inside.max(inside.inside);
    while inside.held {
        inside = calls.1.wait(inside).unwrap_or_else(PoisonError::into_inner);
    }
    inside.inside -= 1;
}

impl Fake {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn fault(&self, fault: Fault) {
        self.state().faults.push(fault);
    }

    fn path(&self, path: &str, at: At) {
        self.state().paths.insert(PathBuf::from(path), at);
    }

    fn inside(&self, disk: &str, subpath: &str, inside: Inside) {
        self.state()
            .inside
            .insert((disk.to_owned(), PathBuf::from(subpath)), inside);
    }

    /// Puts a mount of the named disk, or of a device that is no disk of the
    /// guest, at the path. It shows that directory of the device.
    fn mounted(&self, path: &str, disk: &str, shows: &str, read_only: bool) {
        let mut state = self.state();
        let device = state.device(disk);
        state.add_mount(Path::new(path), device, Path::new(shows), read_only);
    }

    fn mount_calls(&self) -> MutexGuard<'_, MountCalls> {
        self.mount_calls
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// From here a mount call waits inside the call, where the guest holds
    /// its lock, until [`Self::let_mount_calls_go`].
    fn hold_mount_calls(&self) {
        self.mount_calls().held = true;
    }

    fn let_mount_calls_go(&self) {
        self.mount_calls().held = false;
        self.mount_calls.1.notify_all();
    }

    /// The mount calls that are inside the call now.
    fn mount_calls_inside(&self) -> usize {
        self.mount_calls().inside
    }

    /// Whether a mount call came to wait inside the call. It never panics,
    /// so a test can let its threads go before it fails.
    fn a_mount_call_is_held(&self) -> bool {
        came_true(Duration::from_secs(10), || self.mount_calls_inside() > 0)
    }

    fn unmount_calls(&self) -> MutexGuard<'_, MountCalls> {
        self.unmount_calls
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// From here an unmount call waits inside the call, where the guest
    /// holds the lock of the slot, until [`Self::let_unmount_calls_go`].
    fn hold_unmount_calls(&self) {
        self.unmount_calls().held = true;
    }

    fn let_unmount_calls_go(&self) {
        self.unmount_calls().held = false;
        self.unmount_calls.1.notify_all();
    }

    /// Whether an unmount call came to wait inside the call. It never
    /// panics, so a test can let its threads go before it fails.
    fn an_unmount_call_is_held(&self) -> bool {
        came_true(Duration::from_secs(10), || self.unmount_calls().inside > 0)
    }

    fn changes(&self) -> Vec<Change> {
        self.state().changes.clone()
    }

    fn reads(&self) -> usize {
        self.state().reads
    }

    /// The mount table as a test names it: each row without its id, which
    /// says only which mount is which.
    fn mount_table(&self) -> Vec<MountEntry> {
        let without_id = |mount: &MountEntry| MountEntry {
            id: 0,
            ..mount.clone()
        };
        self.state().mounts.iter().map(without_id).collect()
    }

    /// The paths outside a volume that are a directory now.
    fn folders(&self) -> Vec<PathBuf> {
        let state = self.state();
        let mut folders: Vec<PathBuf> = state
            .paths
            .iter()
            .filter(|(_, at)| **at != At::File)
            .map(|(path, _)| path.clone())
            .collect();
        folders.sort();
        folders
    }

    /// The directories of the volume on the disk.
    fn folders_inside(&self, disk: &str) -> Vec<PathBuf> {
        let state = self.state();
        let mut folders: Vec<PathBuf> = state
            .inside
            .iter()
            .filter(|((of, _), inside)| of == disk && **inside == Inside::Folder)
            .map(|((_, subpath), _)| subpath.clone())
            .collect();
        folders.sort();
        folders
    }

    fn read(&self, fault: Fault) -> io::Result<MutexGuard<'_, State>> {
        let mut state = self.state();
        state.reads += 1;
        if state.has(&fault) {
            return Err(io::Error::other("injected"));
        }
        Ok(state)
    }

    /// Notes a call that changes the guest.
    fn change(&self, change: Change) -> MutexGuard<'_, State> {
        let mut state = self.state();
        state.changes.push(change);
        state
    }

    /// Ends a call that changed the guest: the agent dies here if a test
    /// says so, with the change made.
    fn changed(&self, state: MutexGuard<'_, State>) {
        let dies = state.dies_after == Some(state.changes.len());
        drop(state);
        assert!(!dies, "the agent dies");
    }

    fn hold(&self, disk: &str, subpath: &Path) -> Folder {
        self.held.fetch_add(1, Ordering::SeqCst);
        Folder::Volume {
            disk: disk.to_owned(),
            subpath: subpath.to_owned(),
            _hold: Hold(Arc::clone(&self.held)),
        }
    }
}

impl SlotHost for Fake {
    fn slot(&self, slot: u32, left: Option<Duration>) -> Result<SlotAnswer, NoAnswer> {
        let mut state = self.state();
        state.asks.push(slot);
        state.asked_for.push(left);
        let vm_run_id = state.host_runs.as_deref().unwrap_or(VM_RUN_ID).to_owned();
        state
            .host_says
            .get(&slot)
            .cloned()
            .unwrap_or_else(|| Ok(Some(holds(VOLUME_ID, 1))))
            .map(|content| SlotAnswer { vm_run_id, content })
    }
}

/// The slot holds that volume, and it may be mounted.
fn holds(volume_id: &str, number: u64) -> SlotContent {
    SlotContent {
        volume_id: volume_id.to_owned(),
        attachment_id: attachment(number),
        state: SlotState::Mountable,
    }
}

/// The slot holds that volume, and the host is taking it out.
fn leaving(volume_id: &str, number: u64) -> SlotContent {
    SlotContent {
        state: SlotState::Leaving,
        ..holds(volume_id, number)
    }
}

/// As the kernel walks a path: a mount that a later mount covers, at its own
/// path or at a directory above it, is not reached, and of the others the
/// path leads into the deepest.
fn reached<'a>(mounts: &'a [MountEntry], path: &Path) -> Option<&'a MountEntry> {
    mounts
        .iter()
        .enumerate()
        .filter(|(_, mount)| path.starts_with(&mount.path))
        .filter(|(index, mount)| {
            !mounts
                .iter()
                .skip(index + 1)
                .any(|later| mount.path.starts_with(&later.path))
        })
        .map(|(_, mount)| mount)
        .max_by_key(|mount| mount.path.components().count())
}

/// The volumes of a guest whose host is the fake, so each mount and each
/// unmount of these tests asks the fake what the slot holds.
struct Asked {
    volumes: Volumes<Fake>,
    host: Fake,
}

impl Asked {
    fn new(fake: Fake) -> Self {
        Self {
            volumes: Volumes::new(fake.clone()),
            host: fake,
        }
    }

    fn check(&self, request: &VolumeMountCheck) -> Result<(), VolumeError> {
        self.volumes.check(request)
    }

    fn mount(&self, request: &VolumeMount) -> Result<(), MountError> {
        self.volumes.mount(request, &self.host)
    }

    fn unmount(&self, request: &VolumeUnmount) -> Result<(), VolumeError> {
        self.volumes.unmount(request, &self.host)
    }
}

fn guest_path(folder: &Folder) -> io::Result<&Path> {
    match folder {
        Folder::Guest(path) => Ok(path),
        Folder::Volume { .. } => Err(io::Error::other("a directory of a volume")),
    }
}

fn volume_folder(folder: &Folder) -> io::Result<(&str, &Path)> {
    match folder {
        Folder::Volume { disk, subpath, .. } => Ok((disk, subpath)),
        Folder::Guest(_) => Err(io::Error::other("not a directory of a volume")),
    }
}

impl VolumeSystem for Fake {
    type Folder = Folder;

    fn virtio_disks(&self) -> io::Result<Vec<VirtioDisk>> {
        Ok(self.read(Fault::Disks)?.disks.clone())
    }

    fn root_disk(&self) -> io::Result<DeviceNumber> {
        self.read(Fault::Root)?
            .root
            .ok_or_else(|| io::Error::other("no root"))
    }

    fn filesystem(&self, disk: &VirtioDisk) -> io::Result<Option<Uuid>> {
        Ok(self
            .read(Fault::Filesystem)?
            .filesystems
            .get(&disk.name)
            .copied())
    }

    fn mounts(&self) -> io::Result<Vec<MountEntry>> {
        let mut state = self.state();
        state.reads += 1;
        state.table_reads += 1;
        if state.has(&Fault::MountsRead(state.table_reads)) {
            return Err(io::Error::other("injected"));
        }
        let table = state.mounts.clone();
        let read = state.table_reads;
        let names = state.faults.iter().find_map(|fault| match fault {
            Fault::NamesChange {
                after_read,
                one,
                other,
            } if *after_read == read => Some((one.clone(), other.clone())),
            _ => None,
        });
        if let Some((one, other)) = names {
            state.change_names(&one, &other);
        }
        Ok(table)
    }

    fn mount_at(&self, path: &Path) -> io::Result<Option<MountEntry>> {
        let state = self.read(Fault::MountAt)?;
        Ok(reached(&state.mounts, path).cloned())
    }

    fn find_folder(&self, path: &Path) -> io::Result<Found<Folder>> {
        let state = self.read(Fault::FindFolder)?;
        Ok(match state.paths.get(path) {
            None => Found::Absent,
            Some(At::File) => Found::NotFolder,
            Some(At::Used) => Found::Used,
            Some(At::Empty) => Found::Empty(Folder::Guest(path.to_owned())),
        })
    }

    fn make_folder(&self, path: &Path) -> io::Result<Found<Folder>> {
        let mut state = self.change(Change::MakeFolder(path.to_owned()));
        if state.has(&Fault::MakeFolder) {
            return Err(io::Error::other("injected"));
        }
        let used = state.has(&Fault::MadeFolderIsUsed);
        let at = if used { At::Used } else { At::Empty };
        state.paths.insert(path.to_owned(), at);
        self.changed(state);
        Ok(if used {
            Found::Used
        } else {
            Found::Empty(Folder::Guest(path.to_owned()))
        })
    }

    fn private_folder(&self, parent: &Path, name: &str) -> io::Result<Folder> {
        let path = parent.join(name);
        let state = self.change(Change::PrivateFolder(path.clone()));
        if state.has(&Fault::PrivateFolder) {
            return Err(io::Error::other("injected"));
        }
        self.changed(state);
        Ok(Folder::Guest(path))
    }

    fn mount(&self, disk: &VirtioDisk, onto: &Folder) -> io::Result<()> {
        pass(&self.mount_calls);
        let onto = guest_path(onto)?;
        let mut state = self.change(Change::Mount {
            disk: disk.name.clone(),
            onto: onto.to_owned(),
        });
        if state.has(&Fault::Mount) {
            return Err(io::Error::other("injected"));
        }
        if !state.has(&Fault::MountLandsNowhere) {
            let device = if state.has(&Fault::AnotherDeviceLands) {
                OTHER_DEVICE
            } else {
                disk.number
            };
            let read_only = state.has(&Fault::MountLandsReadOnly);
            state.add_mount(onto, device, Path::new("/"), read_only);
        }
        self.changed(state);
        Ok(())
    }

    fn mounted_root(&self, disk: &VirtioDisk, path: &Path) -> io::Result<Folder> {
        let state = self.read(Fault::MountedRoot)?;
        let top = state.mounts.iter().rfind(|mount| mount.path == path);
        if !top.is_some_and(|mount| mount.device == disk.number) {
            return Err(io::Error::other("the disk is not mounted at the path"));
        }
        drop(state);
        Ok(self.hold(&disk.name, Path::new("")))
    }

    fn folder_below(
        &self,
        root: &Folder,
        subpath: &Path,
        made: &mut Vec<PathBuf>,
    ) -> io::Result<Option<Folder>> {
        let (disk, _) = volume_folder(root)?;
        drop(self.read(Fault::FolderBelow)?);
        let mut walked = PathBuf::new();
        for name in subpath {
            walked.push(name);
            let key = (disk.to_owned(), walked.clone());
            let found = self.state().inside.get(&key).copied();
            match found {
                Some(Inside::Folder) => {}
                Some(Inside::File) => return Ok(None),
                None => {
                    let mut state = self.change(Change::MakeBelow {
                        disk: disk.to_owned(),
                        subpath: walked.clone(),
                    });
                    state.inside.insert(key, Inside::Folder);
                    made.push(walked.clone());
                    self.changed(state);
                }
            }
        }
        if self.state().has(&Fault::FolderBelowAfterMaking) {
            return Err(io::Error::other("injected"));
        }
        Ok(Some(self.hold(disk, subpath)))
    }

    fn remove_below(&self, root: &Folder, subpath: &Path) -> io::Result<()> {
        let (disk, _) = volume_folder(root)?;
        let mut state = self.change(Change::RemoveBelow {
            disk: disk.to_owned(),
            subpath: subpath.to_owned(),
        });
        if state.has(&Fault::RemoveBelow) {
            return Err(io::Error::other("injected"));
        }
        let used = state
            .inside
            .keys()
            .any(|(of, inner)| of == disk && inner != subpath && inner.starts_with(subpath));
        if used {
            return Err(io::Error::other("not empty"));
        }
        state.inside.remove(&(disk.to_owned(), subpath.to_owned()));
        self.changed(state);
        Ok(())
    }

    fn bind(&self, source: &Folder, onto: &Folder) -> io::Result<()> {
        let (disk, subpath) = volume_folder(source)?;
        let onto = guest_path(onto)?;
        let shows = Path::new("/").join(subpath);
        let mut state = self.change(Change::Bind {
            disk: disk.to_owned(),
            shows: shows.clone(),
            onto: onto.to_owned(),
        });
        if state.has(&Fault::Bind(onto.to_owned())) {
            return Err(io::Error::other("injected"));
        }
        if !state.has(&Fault::BindLandsNowhere) {
            let device = state.device(disk);
            state.add_mount(onto, device, &shows, false);
        }
        let above = onto.ancestors().skip(1);
        let covered = above.map(|above| Fault::CoveredAfterBind(above.to_owned()));
        for above in covered.filter(|fault| state.has(fault)).collect::<Vec<_>>() {
            if let Fault::CoveredAfterBind(above) = above {
                state.add_mount(&above, OTHER_DEVICE, Path::new("/"), false);
            }
        }
        self.changed(state);
        Ok(())
    }

    /// The mount that the path leads into now, as [`Self::mount_at`] finds
    /// it. The fake holds a directory by its path: a test changes the names
    /// before this call and not after it.
    fn mount_place(&self, path: &Path) -> io::Result<Option<(Folder, u64)>> {
        let state = self.read(Fault::MountPlace)?;
        let Some(parent) = path.parent() else {
            return Ok(None);
        };
        Ok(reached(&state.mounts, path).map(|mount| (Folder::Guest(parent.to_owned()), mount.id)))
    }

    /// As the kernel does it: the mount that is at the name now goes,
    /// whatever mount it is.
    fn unmount(&self, parent: &Folder, name: &OsStr) -> Result<(), UnmountError> {
        pass(&self.unmount_calls);
        let path = guest_path(parent).map_err(UnmountError::Other)?.join(name);
        let mut state = self.change(Change::Unmount(path.clone()));
        if state.has(&Fault::Busy(path.clone())) || self.held.load(Ordering::SeqCst) > 0 {
            return Err(UnmountError::Busy);
        }
        if state.has(&Fault::Unmount) {
            return Err(UnmountError::Other(io::Error::other("injected")));
        }
        let top = state
            .mounts
            .iter()
            .rposition(|mount| mount.path == path)
            .ok_or_else(|| UnmountError::Other(io::Error::other("not mounted")))?;
        state.mounts.remove(top);
        self.changed(state);
        Ok(())
    }

    /// As the kernel does it: a mount of the disk holds the disk.
    fn device_free(&self, disk: &VirtioDisk) -> io::Result<bool> {
        let state = self.read(Fault::DeviceOpen)?;
        let mounted = state.mounts.iter().any(|mount| mount.device == disk.number);
        Ok(!mounted && !state.has(&Fault::DeviceHeld))
    }
}

fn disk(name: &str, minor: u32, bus_device: &str) -> VirtioDisk {
    VirtioDisk {
        name: name.to_owned(),
        number: DeviceNumber { major: 254, minor },
        bus_device: bus_device.to_owned(),
    }
}

/// A guest whose root is `vda`, with the volume `FIRST` in slot 0 (`vdb`),
/// the volume `SECOND` in slot 1 (`vdc`), nothing at any mount path and
/// nothing in a volume.
fn guest() -> (Asked, Fake) {
    let fake = Fake::default();
    {
        let mut state = fake.state();
        state.disks = vec![
            disk("vda", 0, "virtio-mmio.0"),
            disk("vdb", 16, "virtio-mmio.1"),
            disk("vdc", 32, "virtio-mmio.2"),
        ];
        state.root = Some(DeviceNumber {
            major: 254,
            minor: 0,
        });
        state
            .filesystems
            .insert("vdb".to_owned(), FIRST.parse().unwrap());
        state
            .filesystems
            .insert("vdc".to_owned(), SECOND.parse().unwrap());
    }
    (Asked::new(fake.clone()), fake)
}

/// The root of the volume at the path, for writing.
fn root_at(path: &str) -> VolumeMountEntry {
    VolumeMountEntry {
        path: path.to_owned(),
        subpath: None,
        access: WireAccess::Write.into(),
    }
}

/// A directory of the volume at the path, for writing.
fn directory_at(path: &str, subpath: &str) -> VolumeMountEntry {
    VolumeMountEntry {
        subpath: Some(subpath.to_owned()),
        ..root_at(path)
    }
}

fn mount_of(slot: u32, uuid: &str, entries: Vec<VolumeMountEntry>) -> VolumeMount {
    mount_of_attachment(1, slot, uuid, entries)
}

fn mount_of_attachment(
    number: u64,
    slot: u32,
    uuid: &str,
    entries: Vec<VolumeMountEntry>,
) -> VolumeMount {
    validate_mount_volume(MountVolumeRequest {
        slot,
        filesystem_uuid: uuid.to_owned(),
        volume_id: VOLUME_ID.to_owned(),
        vm_run_id: VM_RUN_ID.to_owned(),
        attachment_id: attachment(number),
        entries,
        time_left: None,
    })
    .unwrap()
}

/// The root of a volume at one path, for a caller that lets the mount wait
/// that long for its turn.
fn mount_within(time: Duration, slot: u32, uuid: &str, path: &str) -> VolumeMount {
    validate_mount_volume(MountVolumeRequest {
        slot,
        filesystem_uuid: uuid.to_owned(),
        volume_id: VOLUME_ID.to_owned(),
        vm_run_id: VM_RUN_ID.to_owned(),
        attachment_id: attachment(1),
        entries: vec![root_at(path)],
        time_left: Some(time.try_into().unwrap()),
    })
    .unwrap()
}

/// The root of the first volume at one path.
fn write_first() -> VolumeMount {
    mount_of(0, FIRST, vec![root_at(PATH)])
}

/// The first volume at three paths: its root and two of its directories.
fn three_places() -> VolumeMount {
    mount_of(
        0,
        FIRST,
        vec![
            root_at(PATH),
            directory_at(MODELS, "models/v1"),
            directory_at(CACHE, "cache"),
        ],
    )
}

/// What this guest cannot mount, each a request the wire takes.
fn unsupported_entries() -> [(&'static str, Vec<VolumeMountEntry>); 2] {
    let read = |entry: VolumeMountEntry| VolumeMountEntry {
        access: WireAccess::Read.into(),
        ..entry
    };
    [
        ("a read entry", vec![read(root_at(PATH))]),
        (
            "a read entry after a write entry",
            vec![root_at(PATH), read(directory_at(MODELS, "models"))],
        ),
    ]
}

fn unmount_request(slot: u32) -> VolumeUnmount {
    validate_unmount_volume(UnmountVolumeRequest {
        slot,
        volume_id: VOLUME_ID.to_owned(),
        vm_run_id: VM_RUN_ID.to_owned(),
        attachment_id: attachment(1),
        time_left: None,
    })
    .unwrap()
}

/// The unmount of a slot, for a caller that lets it wait that long for its
/// turn.
fn unmount_within(time: Duration, slot: u32) -> VolumeUnmount {
    validate_unmount_volume(UnmountVolumeRequest {
        slot,
        volume_id: VOLUME_ID.to_owned(),
        vm_run_id: VM_RUN_ID.to_owned(),
        attachment_id: attachment(1),
        time_left: Some(time.try_into().unwrap()),
    })
    .unwrap()
}

fn make(path: &str) -> Change {
    Change::MakeFolder(PathBuf::from(path))
}

fn mount_change(disk: &str, onto: &str) -> Change {
    Change::Mount {
        disk: disk.to_owned(),
        onto: PathBuf::from(onto),
    }
}

fn make_below(subpath: &str) -> Change {
    Change::MakeBelow {
        disk: "vdb".to_owned(),
        subpath: PathBuf::from(subpath),
    }
}

fn remove_below(subpath: &str) -> Change {
    Change::RemoveBelow {
        disk: "vdb".to_owned(),
        subpath: PathBuf::from(subpath),
    }
}

fn bind(shows: &str, onto: &str) -> Change {
    Change::Bind {
        disk: "vdb".to_owned(),
        shows: PathBuf::from(shows),
        onto: PathBuf::from(onto),
    }
}

fn unmount_change(path: &str) -> Change {
    Change::Unmount(PathBuf::from(path))
}

/// A mount of the first volume's disk that shows that directory of it.
fn entry(path: &str, shows: &str) -> MountEntry {
    entry_of(path, 16, shows, false)
}

/// A row as [`Fake::mount_table`] gives it: without the id of the mount.
fn entry_of(path: &str, minor: u32, shows: &str, read_only: bool) -> MountEntry {
    MountEntry {
        id: 0,
        path: PathBuf::from(path),
        device: DeviceNumber { major: 254, minor },
        root: PathBuf::from(shows),
        read_only,
    }
}

/// The changes of [`three_places`] in a guest with nothing at its paths, up
/// to the mount of the device at the base.
fn three_places_to_the_base() -> Vec<Change> {
    vec![
        make(PATH),
        make(MODELS),
        make(CACHE),
        Change::PrivateFolder(PathBuf::from(BASE)),
        mount_change("vdb", BASE),
    ]
}

/// All changes of [`three_places`] in a guest with nothing at its paths.
fn three_places_changes() -> Vec<Change> {
    let mut changes = three_places_to_the_base();
    changes.extend([
        make_below("models"),
        make_below("models/v1"),
        make_below("cache"),
        bind("/", PATH),
        bind("/models/v1", MODELS),
        bind("/cache", CACHE),
    ]);
    changes
}

fn three_places_table() -> [MountEntry; 4] {
    [
        entry(BASE, "/"),
        entry(PATH, "/"),
        entry(MODELS, "/models/v1"),
        entry(CACHE, "/cache"),
    ]
}

fn aftermath(path_bound: bool, undo_complete: bool) -> VolumeMountAftermath {
    VolumeMountAftermath {
        path_bound: Some(path_bound),
        undo_complete: Some(undo_complete),
    }
}

const NOT_KNOWN: VolumeMountAftermath = VolumeMountAftermath {
    path_bound: None,
    undo_complete: None,
};

fn mounts_of_the_first_volume(fake: &Fake) -> Vec<MountEntry> {
    let mut mounts = fake.mount_table();
    mounts.retain(|mount| mount.device.minor == 16);
    mounts
}

/// The order of a mount: each path is tested and made, then the device is
/// mounted once at the base that only the agent can reach, then each
/// directory of the volume is made, then each bind, in the order of the
/// request.
#[test]
fn a_mount_makes_each_path_mounts_the_device_once_at_the_base_and_binds_in_request_order() {
    let (volumes, fake) = guest();

    assert_eq!(volumes.mount(&three_places()), Ok(()));

    assert_eq!(
        fake.changes(),
        [
            make("/mnt/data"),
            make("/mnt/models"),
            make("/mnt/cache"),
            Change::PrivateFolder(PathBuf::from("/run/space-volumes/0")),
            mount_change("vdb", "/run/space-volumes/0"),
            make_below("models"),
            make_below("models/v1"),
            make_below("cache"),
            bind("/", "/mnt/data"),
            bind("/models/v1", "/mnt/models"),
            bind("/cache", "/mnt/cache"),
        ]
    );
    assert_eq!(fake.mount_table(), three_places_table());
}

#[test]
fn the_base_of_a_slot_is_named_by_the_slot_inside_the_agents_own_directory() {
    assert_eq!(BASES_FOLDER, "/run/space-volumes");
    assert_eq!(base_path(0), Path::new("/run/space-volumes/0"));
    assert_eq!(base_path(15), Path::new("/run/space-volumes/15"));

    let (volumes, fake) = guest();
    let second = mount_of(1, SECOND, vec![root_at(PATH)]);
    assert_eq!(volumes.mount(&second), Ok(()));
    assert_eq!(
        fake.mount_table(),
        [
            entry_of("/run/space-volumes/1", 32, "/", false),
            entry_of(PATH, 32, "/", false)
        ]
    );
}

#[test]
fn an_empty_directory_at_a_path_and_a_directory_of_the_volume_are_used_as_they_are() {
    let (volumes, fake) = guest();
    fake.path(MODELS, At::Empty);
    fake.inside("vdb", "models", Inside::Folder);
    fake.inside("vdb", "models/v1", Inside::Folder);

    let request = mount_of(0, FIRST, vec![directory_at(MODELS, "models/v1")]);
    assert_eq!(volumes.mount(&request), Ok(()));

    assert_eq!(
        fake.changes(),
        [
            Change::PrivateFolder(PathBuf::from(BASE)),
            mount_change("vdb", BASE),
            bind("/models/v1", MODELS),
        ]
    );
}

/// One directory at two paths, and the root beside one of its directories.
#[test]
fn one_directory_of_a_volume_shows_at_two_paths() {
    let (volumes, fake) = guest();
    let request = mount_of(
        0,
        FIRST,
        vec![
            directory_at(MODELS, "models"),
            directory_at(CACHE, "models"),
            root_at(PATH),
        ],
    );

    assert_eq!(volumes.mount(&request), Ok(()));

    assert_eq!(
        fake.changes().get(5..),
        Some(
            [
                make_below("models"),
                bind("/models", MODELS),
                bind("/models", CACHE),
                bind("/", PATH),
            ]
            .as_slice()
        )
    );
}

#[test]
fn the_same_mount_again_succeeds_and_changes_nothing() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    let changes = fake.changes();

    assert_eq!(volumes.mount(&three_places()), Ok(()));

    assert_eq!(fake.changes(), changes);
    assert_eq!(fake.mount_table(), three_places_table());
}

/// No request gets here with such a path beside another one: a mount refuses
/// it before. The step is asked by itself, so that it stays right alone.
#[test]
fn a_path_that_shows_the_volume_already_is_not_held_and_the_other_path_is_made() {
    let (volumes, fake) = guest();
    let request = mount_of(0, FIRST, vec![root_at(PATH), root_at(MODELS)]);

    let held = volumes
        .volumes
        .hold_targets(request.places(), vec![Target::Bound, Target::Missing], 0)
        .unwrap();

    let held: Vec<(&str, &Path)> = held
        .iter()
        .map(|(place, folder)| (place.path().expose(), guest_path(folder).unwrap()))
        .collect();
    assert_eq!(held, [(MODELS, Path::new(MODELS))]);
    assert_eq!(fake.changes(), [make(MODELS)]);
}

/// A device at the base of its slot is the disk of the slot. A mount that
/// stopped after the mount at the base is finished by its repeat, also
/// beside a mount that the disk of another slot left when it went off the
/// bus.
#[test]
fn a_mount_whose_device_is_at_its_base_is_finished_beside_a_mount_left_by_a_disk_off_the_bus() {
    let (volumes, fake) = guest();
    fake.mounted(BASE, "vdb", "/", false);
    fake.mounted("/mnt/two", "vdc", "/", false);
    fake.state().disks.retain(|disk| disk.name != "vdc");

    assert_eq!(volumes.mount(&write_first()), Ok(()));

    assert_eq!(
        fake.mount_table(),
        [
            entry(BASE, "/"),
            entry_of("/mnt/two", 32, "/", false),
            entry(PATH, "/"),
        ]
    );
}

/// The bus gives the root disk, and with it each partition of that disk, so
/// their mounts are mounts of no disk that left the bus.
#[test]
fn a_mount_succeeds_beside_the_mounts_of_the_root_disk_and_of_its_last_partition() {
    let (volumes, fake) = guest();
    fake.mounted("/", "vda", "/", false);
    let partition = DeviceNumber {
        major: 254,
        minor: 15,
    };
    fake.state()
        .add_mount(Path::new("/boot"), partition, Path::new("/"), false);

    assert_eq!(volumes.mount(&write_first()), Ok(()));

    assert!(fake.mount_table().contains(&entry(PATH, "/")));
}

/// Each row changes one thing of the guest or of the request. The mount is
/// refused, or fails, before anything in the guest changes. Each failure has
/// its own words, and none of them holds a path.
///
/// The answer gives the two facts of the slot's device when the device is
/// at the base of the slot, or when nothing in the table speaks of another
/// disk. In a row with a mount of something else at the base, with a disk of
/// a slot at a path and at no base, or with a mount of a virtio disk that the
/// bus does not give now, it gives neither. A mount that would go through
/// beside such a mount is refused. The mount of the root disk, or of a
/// partition of it, is no such sign, and a device at the base of its slot
/// keeps its facts beside such a mount.
#[test]
fn a_mount_that_is_refused_changes_nothing() {
    type Arrange = fn(&Fake);
    let none_mounted = aftermath(false, true);
    let rows: [(
        &str,
        Arrange,
        VolumeMount,
        VolumeFailure,
        &str,
        VolumeMountAftermath,
    ); 28] = [
        (
            "a file at the path",
            |fake| fake.path(PATH, At::File),
            write_first(),
            VolumeFailure::PathNotDirectory,
            "the mount path, or a part of it, is not a directory",
            none_mounted,
        ),
        (
            "entries in the directory",
            |fake| fake.path(PATH, At::Used),
            write_first(),
            VolumeFailure::PathNotEmpty,
            "the mount path is a directory that is not empty",
            none_mounted,
        ),
        (
            "entries in the directory of the last of three paths",
            |fake| fake.path(CACHE, At::Used),
            three_places(),
            VolumeFailure::PathNotEmpty,
            "the mount path is a directory that is not empty",
            none_mounted,
        ),
        (
            "something else mounted at the path",
            |fake| fake.mounted(PATH, "tmpfs", "/", false),
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            none_mounted,
        ),
        (
            "the other volume mounted at the path",
            |fake| fake.mounted(PATH, "vdc", "/", false),
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            NOT_KNOWN,
        ),
        (
            "the volume at the path, and its disk off the bus",
            |fake| {
                fake.mounted(PATH, "vdb", "/", false);
                fake.state().disks.retain(|disk| disk.name != "vdb");
            },
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            NOT_KNOWN,
        ),
        (
            "a mount left by a disk off the bus, and the next disk for another path",
            |fake| {
                fake.mounted(PATH, "vdb", "/", false);
                fake.state().disks.retain(|disk| disk.name != "vdb");
            },
            mount_of(0, SECOND, vec![root_at(MODELS)]),
            VolumeFailure::MountFailed,
            "a disk that the bus does not give now is still mounted",
            NOT_KNOWN,
        ),
        (
            "a mount left by a disk off the bus, and the next disk with another file system",
            |fake| {
                fake.mounted(PATH, "vdb", "/", false);
                fake.state().disks.retain(|disk| disk.name != "vdb");
            },
            mount_of(0, FIRST, vec![root_at(MODELS)]),
            VolumeFailure::FilesystemMismatch,
            "the slot's device does not carry the expected file system",
            NOT_KNOWN,
        ),
        (
            "the last partition of the root disk mounted, and a file at the path",
            |fake| {
                let partition = DeviceNumber {
                    major: 254,
                    minor: 15,
                };
                fake.state()
                    .add_mount(Path::new("/"), partition, Path::new("/"), false);
                fake.path(PATH, At::File);
            },
            write_first(),
            VolumeFailure::PathNotDirectory,
            "the mount path, or a part of it, is not a directory",
            none_mounted,
        ),
        (
            "the root disk mounted, and a file at the path",
            |fake| {
                fake.mounted("/", "vda", "/", false);
                fake.path(PATH, At::File);
            },
            write_first(),
            VolumeFailure::PathNotDirectory,
            "the mount path, or a part of it, is not a directory",
            none_mounted,
        ),
        (
            "the volume mounted at the path and not for writing",
            |fake| fake.mounted(PATH, "vdb", "/", true),
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            NOT_KNOWN,
        ),
        (
            "the volume at its base, and at the path not for writing",
            |fake| {
                fake.mounted(BASE, "vdb", "/", false);
                fake.mounted(PATH, "vdb", "/", true);
            },
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            aftermath(true, false),
        ),
        (
            "the same, and a mount left by the disk of another slot off the bus",
            |fake| {
                fake.mounted(BASE, "vdb", "/", false);
                fake.mounted(PATH, "vdb", "/", true);
                fake.mounted("/mnt/two", "vdc", "/", false);
                fake.state().disks.retain(|disk| disk.name != "vdc");
            },
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            aftermath(true, false),
        ),
        (
            "another directory of the volume at the path",
            |fake| fake.mounted(PATH, "vdb", "/models", false),
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            NOT_KNOWN,
        ),
        (
            "the root of the volume at the path of a directory",
            |fake| fake.mounted(MODELS, "vdb", "/", false),
            three_places(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            NOT_KNOWN,
        ),
        (
            "a slot past the last disk",
            |_| {},
            mount_of(2, FIRST, vec![root_at(PATH)]),
            VolumeFailure::DeviceNotFound,
            "the slot has no block device in this guest",
            NOT_KNOWN,
        ),
        (
            "a root that is no virtio disk",
            |fake| fake.state().root = Some(OTHER_DEVICE),
            write_first(),
            VolumeFailure::DeviceNotFound,
            "the slot has no block device in this guest",
            NOT_KNOWN,
        ),
        (
            "a path that is refused and a slot past the last disk",
            |fake| fake.path(PATH, At::Used),
            mount_of(2, FIRST, vec![root_at(PATH)]),
            VolumeFailure::PathNotEmpty,
            "the mount path is a directory that is not empty",
            NOT_KNOWN,
        ),
        (
            "another file system on the slot's disk",
            |_| {},
            mount_of(0, SECOND, vec![root_at(PATH)]),
            VolumeFailure::FilesystemMismatch,
            "the slot's device does not carry the expected file system",
            none_mounted,
        ),
        (
            "no file system on the slot's disk",
            |fake| {
                fake.state().filesystems.remove("vdb");
            },
            write_first(),
            VolumeFailure::FilesystemMismatch,
            "the slot's device does not carry the expected file system",
            none_mounted,
        ),
        (
            "the volume at the path and another file system named",
            |fake| fake.mounted(PATH, "vdb", "/", false),
            mount_of(0, SECOND, vec![root_at(PATH)]),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
            NOT_KNOWN,
        ),
        (
            "a disk that cannot be read",
            |fake| fake.fault(Fault::Filesystem),
            write_first(),
            VolumeFailure::MountFailed,
            "the slot's device could not be read",
            none_mounted,
        ),
        (
            "block devices that cannot be listed",
            |fake| fake.fault(Fault::Disks),
            write_first(),
            VolumeFailure::MountFailed,
            "the block devices could not be read",
            NOT_KNOWN,
        ),
        (
            "a root that cannot be found",
            |fake| fake.fault(Fault::Root),
            write_first(),
            VolumeFailure::MountFailed,
            "the block devices could not be read",
            NOT_KNOWN,
        ),
        (
            "a mount table that cannot be read",
            |fake| fake.fault(Fault::MountsRead(1)),
            write_first(),
            VolumeFailure::MountFailed,
            "the mount table could not be read",
            NOT_KNOWN,
        ),
        (
            "a path that cannot be read",
            |fake| fake.fault(Fault::FindFolder),
            write_first(),
            VolumeFailure::MountFailed,
            "the mount path could not be read",
            none_mounted,
        ),
        (
            "something else mounted at the base of the slot",
            |fake| fake.mounted(BASE, "tmpfs", "/", false),
            write_first(),
            VolumeFailure::MountFailed,
            "another mount is at the base of the slot",
            NOT_KNOWN,
        ),
        (
            "the volume mounted at the base and not for writing",
            |fake| fake.mounted(BASE, "vdb", "/", true),
            write_first(),
            VolumeFailure::MountFailed,
            "another mount is at the base of the slot",
            NOT_KNOWN,
        ),
    ];

    for (name, arrange, request, failure, message, facts) in rows {
        let (volumes, fake) = guest();
        arrange(&fake);
        let (mounts, folders) = (fake.mount_table(), fake.folders());

        let Err(error) = volumes.mount(&request) else {
            panic!("{name}: the mount was not refused");
        };

        assert_eq!(error.failure(), failure, "{name}");
        assert_eq!(error.message(), message, "{name}");
        assert_eq!(error.aftermath(), facts, "{name}");
        assert_eq!(fake.changes(), NO_CHANGE, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
        assert!(!error.message().contains("/mnt"), "{name}");
    }
}

#[test]
fn a_mount_with_an_entry_that_is_not_for_writing_is_refused_before_any_system_call() {
    for (name, entries) in unsupported_entries() {
        let (volumes, fake) = guest();

        let error = volumes.mount(&mount_of(0, FIRST, entries)).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::EntriesUnsupported, "{name}");
        assert_eq!(
            error.message(),
            "this guest mounts a volume only for writing",
            "{name}"
        );
        assert_eq!(error.aftermath(), NOT_KNOWN, "{name}");
        assert_eq!(fake.reads(), 0, "{name}");
        assert_eq!(fake.changes(), NO_CHANGE, "{name}");
    }
}

fn check_request(entries: Vec<VolumeMountEntry>) -> VolumeMountCheck {
    validate_check_volume_mount(CheckVolumeMountRequest {
        entries,
        time_left: None,
    })
    .unwrap()
}

/// The check of the root of a volume at one path, for a caller that lets it
/// wait that long for its turn.
fn check_within(time: Duration, path: &str) -> VolumeMountCheck {
    validate_check_volume_mount(CheckVolumeMountRequest {
        entries: vec![root_at(path)],
        time_left: Some(time.try_into().unwrap()),
    })
    .unwrap()
}

/// Each row changes one thing of the guest. The check answers for the paths
/// what a mount of a disk that is there answers, and changes nothing.
#[test]
fn a_check_answers_for_each_path_as_a_mount_does_and_changes_nothing() {
    type Arrange = fn(&Fake);
    let rows: [(&str, Arrange, Result<(), VolumeFailure>); 9] = [
        ("nothing at the paths", |_| {}, Ok(())),
        (
            "an empty directory",
            |fake| fake.path(PATH, At::Empty),
            Ok(()),
        ),
        (
            "a file at the path",
            |fake| fake.path(PATH, At::File),
            Err(VolumeFailure::PathNotDirectory),
        ),
        (
            "entries in the directory",
            |fake| fake.path(PATH, At::Used),
            Err(VolumeFailure::PathNotEmpty),
        ),
        (
            "entries in the directory of the last path",
            |fake| fake.path(CACHE, At::Used),
            Err(VolumeFailure::PathNotEmpty),
        ),
        (
            "something else mounted at the path",
            |fake| fake.mounted(PATH, "tmpfs", "/", false),
            Err(VolumeFailure::PathIsMountPoint),
        ),
        (
            "another volume mounted at the last path",
            |fake| fake.mounted(CACHE, "vdc", "/", false),
            Err(VolumeFailure::PathIsMountPoint),
        ),
        (
            "a mount table that cannot be read",
            |fake| fake.fault(Fault::MountsRead(1)),
            Err(VolumeFailure::MountFailed),
        ),
        (
            "a path that cannot be read",
            |fake| fake.fault(Fault::FindFolder),
            Err(VolumeFailure::MountFailed),
        ),
    ];

    for (name, arrange, expected) in rows {
        let (volumes, fake) = guest();
        arrange(&fake);
        let (mounts, folders) = (fake.mount_table(), fake.folders());
        let entries = vec![
            root_at(PATH),
            directory_at(MODELS, "models/v1"),
            directory_at(CACHE, "cache"),
        ];

        let answer = volumes.check(&check_request(entries));

        if let Err(error) = &answer {
            assert!(!error.message().contains("/mnt"), "{name}");
        }
        assert_eq!(answer.map_err(|error| error.failure()), expected, "{name}");
        assert_eq!(fake.changes(), NO_CHANGE, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");

        fake.state().table_reads = 0;
        let mount = volumes.mount(&three_places());
        assert_eq!(mount.map_err(|error| error.failure()), expected, "{name}");
    }
}

/// The check names no slot, so it cannot know the mount at the path as the
/// caller's own: a mount of the same volume again succeeds, a check does not.
#[test]
fn a_check_refuses_a_path_that_holds_a_mount_of_any_disk() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    let changes = fake.changes();

    let error = volumes
        .check(&check_request(vec![root_at(PATH)]))
        .unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::PathIsMountPoint);
    assert_eq!(fake.changes(), changes);
    assert_eq!(volumes.mount(&write_first()), Ok(()));
}

#[test]
fn a_check_needs_no_disk_in_the_guest() {
    let (volumes, fake) = guest();
    {
        let mut state = fake.state();
        state.disks.clear();
        state.root = None;
        state.filesystems.clear();
    }
    for fault in [Fault::Disks, Fault::Root, Fault::Filesystem] {
        fake.fault(fault);
    }

    assert_eq!(volumes.check(&check_request(vec![root_at(PATH)])), Ok(()));

    // The mount table and the path, and no read of a disk.
    assert_eq!(fake.reads(), 2);
    assert_eq!(fake.changes(), NO_CHANGE);
}

#[test]
fn a_check_with_an_entry_that_is_not_for_writing_is_refused_before_any_system_call() {
    for (name, entries) in unsupported_entries() {
        let (volumes, fake) = guest();

        let error = volumes.check(&check_request(entries)).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::EntriesUnsupported, "{name}");
        assert_eq!(fake.reads(), 0, "{name}");
        assert_eq!(fake.changes(), NO_CHANGE, "{name}");
    }
}

/// How long a test waits for what must not come. A call that does not wait
/// where it must comes within a few instructions, so the wrong order is seen
/// well inside this time; the right order is held by a gate, not by this time.
const MUST_NOT_COME: Duration = Duration::from_millis(300);

/// The thread of a call that must wait at a lock, for the question whether
/// it stands there. A test that only saw the thread start could let the
/// other call go while the thread is still before its call, and would then
/// pass with no wait at the lock.
#[derive(Default)]
struct Caller {
    /// Where the kernel says what the thread does.
    state: OnceLock<PathBuf>,
}

impl Caller {
    /// The thread says which it is, right before it makes its call.
    fn starts(&self) {
        let thread = std::fs::read_link("/proc/thread-self").unwrap_or_default();
        let state = Path::new("/proc").join(thread).join("stat");
        assert!(self.state.set(state).is_ok(), "one thread for one caller");
    }

    /// The thread started and waits in the kernel. A call makes no system
    /// call between its start and its first lock, so the thread waits at a
    /// lock. A thread that the kernel only keeps from running does not
    /// count: it is ready to run, and does not wait.
    fn stands_at_a_lock(&self) -> bool {
        self.state.get().is_some_and(|state| waits(state))
    }
}

/// Whether the thread of that state file waits. The state is the first
/// field after the name of the thread, and `S` is a thread that sleeps
/// until another wakes it.
#[cfg(target_os = "linux")]
fn waits(state: &Path) -> bool {
    std::fs::read_to_string(state).is_ok_and(|state| {
        let after_the_name = state.rsplit_once(") ").map(|(_, fields)| fields);
        after_the_name.is_some_and(|fields| fields.starts_with("S "))
    })
}

/// A system without that file gives no such sign. There the start of the
/// thread stands for it, and the time of [`MUST_NOT_COME`] is a bound and
/// not a proof.
#[cfg(not(target_os = "linux"))]
fn waits(_state: &Path) -> bool {
    true
}

/// A mount makes its directory before it binds. A check that ran between
/// the two would pass a path that is taken. Here the mount is held inside
/// its mount call, with its directory made, and the check starts then. The
/// mount is let go only after the check stands at the lock.
#[test]
fn a_check_waits_for_a_mount_in_progress() {
    let (volumes, fake) = guest();
    fake.hold_mount_calls();
    let caller = Caller::default();
    let request = check_request(vec![root_at(PATH)]);

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.mount(&write_first()));
        let mount_held = fake.a_mount_call_is_held();
        let reads = fake.reads();
        let check = scope.spawn(|| {
            caller.starts();
            volumes.check(&request).map_err(|error| error.failure())
        });
        let check_waits = came_true(Duration::from_secs(10), || {
            check.is_finished() || caller.stands_at_a_lock()
        }) && caller.stands_at_a_lock();
        // The mount is held, so a read of the guest can only be the check's.
        let ran_inside = came_true(MUST_NOT_COME, || {
            check.is_finished() || fake.reads() != reads
        });
        fake.let_mount_calls_go();

        assert!(mount_held, "the mount did not reach its mount call");
        assert!(check_waits, "the check did not come to wait at a lock");
        assert!(!ran_inside, "the check ran inside the mount in progress");
        assert_eq!(
            check.join().ok(),
            Some(Err(VolumeFailure::PathIsMountPoint)),
            "the check after the mount"
        );
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
    });
}

/// An unmount that ran inside a mount would find no mount to take off, and
/// the mount would then stay. Here the mount is held inside its first mount
/// call, and the unmount starts then. The mount is let go only after the
/// unmount stands at a lock; an unmount that stands at a later lock than
/// that of its slot has asked the host by then.
#[test]
fn an_unmount_waits_for_a_mount_in_progress() {
    let (volumes, fake) = guest();
    fake.hold_mount_calls();
    let caller = Caller::default();
    let request = unmount_request(0);

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.mount(&three_places()));
        let mount_held = fake.a_mount_call_is_held();
        let unmount = scope.spawn(|| {
            caller.starts();
            volumes.unmount(&request)
        });
        let unmount_waits = came_true(Duration::from_secs(10), || {
            unmount.is_finished() || caller.stands_at_a_lock()
        }) && caller.stands_at_a_lock();
        // The mount asked the host once. An unmount that does not wait asks
        // next, before the mount is let go.
        let ran_inside = came_true(MUST_NOT_COME, || {
            unmount.is_finished() || fake.state().asks.len() > 1
        });
        fake.let_mount_calls_go();

        assert!(mount_held, "the mount did not reach its mount call");
        assert!(unmount_waits, "the unmount did not come to wait at a lock");
        assert!(!ran_inside, "the unmount ran inside the mount in progress");
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
        assert_eq!(unmount.join().ok(), Some(Ok(())), "the unmount after it");
    });

    assert_eq!(fake.state().asks, [0, 0]);
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// The unmount of another slot changes the same mount table, so it waits as
/// well. The lock of its own slot is free: the host is asked, and then the
/// unmount stands before the lock of the guest and reads nothing of the
/// guest until the mount is done.
#[test]
fn an_unmount_of_another_slot_waits_for_a_mount_in_progress() {
    let (volumes, fake) = guest();
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    assert_eq!(volumes.mount(&second), Ok(()));
    fake.hold_mount_calls();

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.mount(&three_places()));
        let mount_held = fake.a_mount_call_is_held();
        let reads = fake.reads();
        let unmount = scope.spawn(|| volumes.unmount(&unmount_request(1)));
        let unmount_taken = came_true(Duration::from_secs(10), || fake.state().asks == [1, 0, 1]);
        // The mount is held, so a read of the guest can only be the
        // unmount's.
        let ran_inside = came_true(MUST_NOT_COME, || {
            unmount.is_finished() || fake.reads() != reads
        });
        fake.let_mount_calls_go();

        assert!(mount_held, "the mount did not reach its mount call");
        assert!(unmount_taken, "the unmount did not ask the host");
        assert!(!ran_inside, "the unmount ran inside the mount in progress");
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
        assert_eq!(unmount.join().ok(), Some(Ok(())), "the unmount after it");
    });

    assert_eq!(fake.mount_table(), three_places_table());
}

/// What the host can say of slot 0 that takes no call for [`VOLUME_ID`] at
/// attachment 1, and the reason of each. A host at attachment 2 is the case
/// of an older call that comes after a newer one.
fn answers_that_take_no_call() -> [(&'static str, HostSays, VolumeFailure); 7] {
    [
        (
            "another volume that is leaving",
            Ok(Some(leaving("volume-b", 1))),
            VolumeFailure::SlotMismatch,
        ),
        (
            "a newer attachment of the volume, leaving",
            Ok(Some(leaving(VOLUME_ID, 2))),
            VolumeFailure::SlotMismatch,
        ),
        ("no answer", Err(NoAnswer), VolumeFailure::SlotUnconfirmed),
        ("an empty slot", Ok(None), VolumeFailure::SlotMismatch),
        (
            "another volume",
            Ok(Some(holds("volume-b", 1))),
            VolumeFailure::SlotMismatch,
        ),
        (
            "a newer attachment",
            Ok(Some(holds(VOLUME_ID, 2))),
            VolumeFailure::SlotMismatch,
        ),
        (
            "an attachment the call is ahead of",
            Ok(Some(holds(VOLUME_ID, 0))),
            VolumeFailure::SlotMismatch,
        ),
    ]
}

#[test]
fn a_mount_the_host_does_not_take_reads_nothing_and_changes_nothing() {
    // An unmount is taken of a volume that is leaving; a mount is not.
    let leaving_volume = (
        "the volume of the call, leaving",
        Ok(Some(leaving(VOLUME_ID, 1))),
        VolumeFailure::SlotLeaving,
    );
    for (row, says, failure) in answers_that_take_no_call()
        .into_iter()
        .chain([leaving_volume])
    {
        let (volumes, fake) = guest();
        fake.state().host_says.insert(0, says);

        let refused = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(refused.failure(), failure, "{row}");
        assert_eq!(
            refused.aftermath(),
            VolumeMountAftermath {
                path_bound: None,
                undo_complete: None,
            },
            "{row}"
        );
        assert_eq!(fake.state().asks, [0], "{row}");
        assert_eq!(fake.reads(), 0, "{row}");
        assert_eq!(fake.changes(), NO_CHANGE, "{row}");
        assert_eq!(fake.folders(), Vec::<PathBuf>::new(), "{row}");
    }
}

/// The host holds the volume and the attachment of the call and runs another
/// VM than the call means. So does a call that names no VM. The guest does
/// nothing for it, and says so also when the slot is empty or its volume is
/// leaving.
#[test]
fn a_call_for_another_vm_run_is_refused_by_its_name_and_changes_nothing() {
    let another = "88888888-0000-4000-8000-000000000002";
    let mount_for = |run: &str| {
        validate_mount_volume(MountVolumeRequest {
            slot: 0,
            filesystem_uuid: FIRST.to_owned(),
            volume_id: VOLUME_ID.to_owned(),
            vm_run_id: run.to_owned(),
            attachment_id: attachment(1),
            entries: vec![root_at(PATH)],
            time_left: None,
        })
        .unwrap()
    };
    let unmount_for = |run: &str| {
        validate_unmount_volume(UnmountVolumeRequest {
            slot: 0,
            volume_id: VOLUME_ID.to_owned(),
            vm_run_id: run.to_owned(),
            attachment_id: attachment(1),
            time_left: None,
        })
        .unwrap()
    };
    let rows = [
        ("the volume of the call", Some(holds(VOLUME_ID, 1))),
        ("the volume, leaving", Some(leaving(VOLUME_ID, 1))),
        ("an empty slot", None),
    ];
    for run in [another, ""] {
        for (row, content) in rows.clone() {
            let (volumes, fake) = guest();
            assert_eq!(volumes.mount(&write_first()), Ok(()), "{row}");
            let (mounted, changes, reads) = (fake.mount_table(), fake.changes(), fake.reads());
            fake.state().host_says.insert(0, Ok(content));

            let mount = volumes.mount(&mount_for(run)).unwrap_err();
            let unmount = volumes.unmount(&unmount_for(run)).unwrap_err();

            assert_eq!(mount.failure(), VolumeFailure::WrongVm, "{run:?} {row}");
            assert_eq!(mount.aftermath(), NOT_KNOWN, "{run:?} {row}");
            assert_eq!(unmount.failure(), VolumeFailure::WrongVm, "{run:?} {row}");
            assert_eq!(fake.mount_table(), mounted, "{run:?} {row}");
            assert_eq!(fake.changes(), changes, "{run:?} {row}");
            assert_eq!(fake.reads(), reads, "{run:?} {row}");
        }
    }

    // The VM started again: the calls of the run before are refused.
    let (volumes, fake) = guest();
    fake.state().host_runs = Some(another.to_owned());
    let late = volumes.mount(&write_first()).unwrap_err();
    assert_eq!(late.failure(), VolumeFailure::WrongVm);
    assert_eq!(fake.changes(), NO_CHANGE);
    assert_eq!(volumes.mount(&mount_for(another)), Ok(()));
}

#[test]
fn an_unmount_the_host_does_not_take_reads_nothing_and_leaves_every_mount() {
    for (row, says, failure) in answers_that_take_no_call() {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&three_places()), Ok(()), "{row}");
        let (mounted, changes, reads) = (fake.mount_table(), fake.changes(), fake.reads());
        fake.state().host_says.insert(0, says);

        let refused = volumes.unmount(&unmount_request(0)).unwrap_err();

        assert_eq!(refused.failure(), failure, "{row}");
        assert_eq!(fake.state().asks, [0, 0], "{row}");
        assert_eq!(fake.mount_table(), mounted, "{row}");
        assert_eq!(mounted.len(), 4, "{row}");
        assert_eq!(fake.changes(), changes, "{row}");
        assert_eq!(fake.reads(), reads, "{row}");
    }
}

/// The guest keeps no answer of the host. A call that was taken a moment ago
/// is refused when the host holds something else by now, and taken again
/// when the host holds the volume of the call again.
#[test]
fn each_call_asks_the_host_and_no_call_keeps_the_answer_of_another() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    assert_eq!(volumes.mount(&write_first()), Ok(()), "the repeat");
    assert_eq!(fake.state().asks, [0, 0]);
    let mounted = fake.mount_table();

    fake.state()
        .host_says
        .insert(0, Ok(Some(holds(VOLUME_ID, 2))));
    let mount = volumes.mount(&write_first()).unwrap_err();
    let unmount = volumes.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(mount.failure(), VolumeFailure::SlotMismatch);
    assert_eq!(unmount.failure(), VolumeFailure::SlotMismatch);
    assert_eq!(fake.mount_table(), mounted);

    fake.state().host_says.remove(&0);
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(fake.state().asks, [0, 0, 0, 0, 0]);
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// The host is asked for the slot of the call, and its answer for one slot
/// takes no call of another.
#[test]
fn a_call_is_taken_by_the_answer_for_its_own_slot() {
    let (volumes, fake) = guest();
    fake.state().host_says.insert(0, Ok(None));

    let second = mount_of(1, SECOND, vec![root_at(MODELS)]);
    assert_eq!(volumes.mount(&second), Ok(()));
    assert_eq!(
        volumes.mount(&write_first()).unwrap_err().failure(),
        VolumeFailure::SlotMismatch
    );
    assert_eq!(volumes.unmount(&unmount_request(1)), Ok(()));
    assert_eq!(fake.state().asks, [1, 0, 1]);
}

/// The host makes a slot "leaving" before it sends the unmount. An unmount
/// is taken on that answer, and so is its repeat, which changes nothing.
#[test]
fn an_unmount_is_taken_of_a_volume_that_is_leaving_and_so_is_its_repeat() {
    let (volumes, fake, others) = two_volumes();
    fake.state()
        .host_says
        .insert(0, Ok(Some(leaving(VOLUME_ID, 1))));
    let before = fake.changes().len();

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));

    assert_eq!(
        unmounts_since(&fake, before),
        [CACHE, MODELS, PATH, BASE].map(unmount_change)
    );
    assert_eq!(fake.mount_table(), others);
    let after = fake.changes().len();

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()), "the repeat");

    assert_eq!(unmounts_since(&fake, after), NO_CHANGE);
    assert_eq!(fake.mount_table(), others);
}

/// A mount of a claim can wait for the lock of its slot while the unmount of
/// that claim runs. The host made the slot "leaving" before it sent the
/// unmount, so the mount is not taken when its turn comes: it would mount the
/// disk after the unmount answered. Here the unmount holds the slot until
/// the host answers it, and the mount starts then. The host answers only
/// after the mount stands at the lock.
#[test]
fn a_mount_that_waits_for_the_unmount_of_its_claim_mounts_nothing() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.state()
        .host_says
        .insert(0, Ok(Some(leaving(VOLUME_ID, 1))));
    let slow = SlowHost::new(&fake, 0);
    let before = fake.changes().len();
    let caller = Caller::default();
    let request = three_places();

    std::thread::scope(|scope| {
        let unmount = scope.spawn(|| volumes.volumes.unmount(&unmount_request(0), &slow));
        let unmount_asked = came_true(Duration::from_secs(10), || {
            slow.asked.load(Ordering::SeqCst)
        });
        let mount = scope.spawn(|| {
            caller.starts();
            volumes.mount(&request)
        });
        let mount_waits = came_true(Duration::from_secs(10), || {
            mount.is_finished() || caller.stands_at_a_lock()
        }) && caller.stands_at_a_lock();
        // The fake was asked once, by the mount that made the three places.
        // Before the slow host answers, a second question can only be the
        // one of the mount that must wait.
        let ran_inside = came_true(MUST_NOT_COME, || {
            mount.is_finished() || fake.state().asks.len() > 1
        });
        slow.answer();
        let unmounted = unmount.join().ok();
        let mounted = mount.join().ok();

        assert!(unmount_asked, "the unmount did not ask the host");
        assert!(mount_waits, "the mount did not come to wait at a lock");
        assert!(!ran_inside, "the mount ran inside the unmount in progress");
        assert_eq!(unmounted, Some(Ok(())), "the unmount in progress");
        let refused = mounted
            .expect("the mount ended")
            .expect_err("the mount after the unmount of its claim is refused");
        assert_eq!(refused.failure(), VolumeFailure::SlotLeaving);
        assert_eq!(refused.aftermath(), NOT_KNOWN);
    });

    // The unmount asked, then the mount.
    assert_eq!(fake.state().asks, [0, 0, 0]);
    assert_eq!(
        unmounts_since(&fake, before),
        [CACHE, MODELS, PATH, BASE].map(unmount_change),
        "the unmount alone changed the guest"
    );
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// The same for a mount that comes late, after the unmount of its claim
/// answered: it reads nothing and mounts nothing.
#[test]
fn a_mount_that_comes_after_the_unmount_of_its_claim_mounts_nothing() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.state()
        .host_says
        .insert(0, Ok(Some(leaving(VOLUME_ID, 1))));
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    let (changes, reads, folders) = (fake.changes(), fake.reads(), fake.folders());

    let refused = volumes.mount(&three_places()).unwrap_err();

    assert_eq!(refused.failure(), VolumeFailure::SlotLeaving);
    assert_eq!(refused.message(), "the volume is leaving the slot");
    assert_eq!(refused.aftermath(), NOT_KNOWN);
    assert_eq!(fake.state().asks, [0, 0, 0]);
    assert_eq!(fake.reads(), reads);
    assert_eq!(fake.changes(), changes);
    assert_eq!(fake.folders(), folders);
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// The slot lock, and not the answer of the host alone, keeps a mount out of
/// an unmount in progress. Here the host says "mountable" when the unmount
/// asks, and the unmount is held inside its first unmount call. A mount of
/// the same claim starts then. The host makes the slot "leaving" only after
/// the mount stands at a lock, and then the unmount is let go. A mount that
/// asked while the unmount ran got the answer "mountable", and would mount
/// the disk again after the unmount.
#[test]
fn a_mount_asks_the_host_only_after_the_unmount_in_progress_of_its_slot() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.hold_unmount_calls();
    let before = fake.changes().len();
    let caller = Caller::default();
    let request = three_places();

    std::thread::scope(|scope| {
        let unmount = scope.spawn(|| volumes.unmount(&unmount_request(0)));
        let unmount_held = fake.an_unmount_call_is_held();
        let mount = scope.spawn(|| {
            caller.starts();
            volumes.mount(&request)
        });
        let mount_waits = came_true(Duration::from_secs(10), || {
            mount.is_finished() || caller.stands_at_a_lock()
        }) && caller.stands_at_a_lock();
        // The first mount asked, and then the unmount. Before the unmount is
        // let go, a third question can only be the one of the mount that
        // must wait.
        let asked_inside = came_true(MUST_NOT_COME, || {
            mount.is_finished() || fake.state().asks.len() > 2
        });
        fake.state()
            .host_says
            .insert(0, Ok(Some(leaving(VOLUME_ID, 1))));
        fake.let_unmount_calls_go();
        let unmounted = unmount.join().ok();
        let mounted = mount.join().ok();

        assert!(unmount_held, "the unmount did not reach its unmount call");
        assert!(mount_waits, "the mount did not come to wait at a lock");
        assert!(
            !asked_inside,
            "the mount asked inside the unmount in progress"
        );
        assert_eq!(unmounted, Some(Ok(())), "the unmount in progress");
        let refused = mounted
            .expect("the mount ended")
            .expect_err("the mount after the unmount of its claim is refused");
        assert_eq!(refused.failure(), VolumeFailure::SlotLeaving);
        assert_eq!(refused.message(), "the volume is leaving the slot");
        assert_eq!(refused.aftermath(), NOT_KNOWN);
    });

    // The first mount asked, then the unmount, then the mount that waited.
    assert_eq!(fake.state().asks, [0, 0, 0]);
    assert_eq!(
        unmounts_since(&fake, before),
        [CACHE, MODELS, PATH, BASE].map(unmount_change),
        "the unmount alone changed the guest"
    );
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// The refusal of a mount that names the volume and attachment of the last
/// unmount of its slot that was answered "done".
const UNMOUNTED: &str =
    "the guest unmounted the volume of this attachment; a mount needs a new attachment id";

/// The host can say "mountable" for an attachment also after its own
/// unmount: the unmount came with no "leaving" before it, or the host took
/// the "leaving" back. The guest notes the unmount that it answered "done",
/// so the mount of that attachment that comes late is refused: it reads
/// nothing and mounts nothing. A mount of a new attachment is taken.
#[test]
fn a_mount_of_the_attachment_of_a_done_unmount_is_refused_while_the_host_says_mountable() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    let (changes, reads, folders) = (fake.changes(), fake.reads(), fake.folders());

    for call in ["the mount that comes late", "its repeat"] {
        let refused = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(refused.failure(), VolumeFailure::SlotLeaving, "{call}");
        assert_eq!(refused.message(), UNMOUNTED, "{call}");
        assert_eq!(refused.aftermath(), NOT_KNOWN, "{call}");
        assert_eq!(fake.reads(), reads, "{call}");
        assert_eq!(fake.changes(), changes, "{call}");
        assert_eq!(fake.folders(), folders, "{call}");
        assert_eq!(fake.mount_table(), NO_MOUNT, "{call}");
    }
    assert_eq!(fake.state().asks, [0, 0, 0, 0], "each call asked the host");

    fake.state()
        .host_says
        .insert(0, Ok(Some(holds(VOLUME_ID, 2))));
    let newer = mount_of_attachment(2, 0, FIRST, vec![root_at(PATH)]);
    assert_eq!(volumes.mount(&newer), Ok(()), "a new attachment");
    assert_eq!(fake.mount_table(), [entry(BASE, "/"), entry(PATH, "/")]);
}

/// The note is of one slot, and of an unmount that was answered "done",
/// also one that found nothing mounted. An unmount of slot 0 keeps no mount
/// of slot 1 out, also when both calls name one volume and one attachment, and
/// the unmount of slot 1 then keeps the mount of slot 1 out. An unmount that
/// failed leaves no note, so the same mount is taken again.
#[test]
fn the_note_of_an_unmount_is_of_its_slot_and_only_of_an_unmount_that_was_done() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(fake.changes(), NO_CHANGE, "nothing was mounted");
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    assert_eq!(volumes.mount(&second), Ok(()), "the other slot");
    assert_eq!(fake.mount_table().len(), 2);
    let late = volumes.mount(&write_first()).unwrap_err();
    assert_eq!(late.failure(), VolumeFailure::SlotLeaving);
    assert_eq!(late.message(), UNMOUNTED);
    assert_eq!(fake.mount_table().len(), 2);
    assert_eq!(volumes.unmount(&unmount_request(1)), Ok(()));
    let late = volumes.mount(&second).unwrap_err();
    assert_eq!(late.failure(), VolumeFailure::SlotLeaving, "slot 1");
    assert_eq!(late.message(), UNMOUNTED, "slot 1");
    assert_eq!(fake.mount_table(), NO_MOUNT);

    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    fake.fault(Fault::DeviceHeld);
    let held = volumes.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(held.failure(), VolumeFailure::UnmountBusy);
    assert_eq!(fake.mount_table(), NO_MOUNT, "each mount went off");
    fake.state().faults.clear();

    assert_eq!(
        volumes.mount(&write_first()),
        Ok(()),
        "after a failed unmount"
    );
    assert_eq!(fake.mount_table(), [entry(BASE, "/"), entry(PATH, "/")]);
}

/// A mount that is done is not answered again once the host made the slot
/// "leaving": the repeat is refused, reads nothing, and the mounts stay for
/// the unmount.
#[test]
fn a_repeat_of_a_done_mount_is_refused_once_the_host_made_the_slot_leaving() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.state()
        .host_says
        .insert(0, Ok(Some(leaving(VOLUME_ID, 1))));
    let (changes, reads) = (fake.changes(), fake.reads());

    let refused = volumes.mount(&three_places()).unwrap_err();

    assert_eq!(refused.failure(), VolumeFailure::SlotLeaving);
    assert_eq!(refused.message(), "the volume is leaving the slot");
    assert_eq!(refused.aftermath(), NOT_KNOWN);
    assert_eq!(fake.reads(), reads);
    assert_eq!(fake.changes(), changes);
    assert_eq!(fake.mount_table(), three_places_table());
}

/// A request this guest cannot mount is refused as it stands, so the host is
/// not asked for it.
#[test]
fn a_request_the_guest_cannot_mount_asks_the_host_nothing() {
    for (row, entries) in unsupported_entries() {
        let (volumes, fake) = guest();

        let refused = volumes.mount(&mount_of(0, FIRST, entries)).unwrap_err();

        assert_eq!(
            refused.failure(),
            VolumeFailure::EntriesUnsupported,
            "{row}"
        );
        assert_eq!(fake.state().asks, Vec::<u32>::new(), "{row}");
    }
}

/// A host that says what the fake says, and of one slot only after the test
/// lets it.
struct SlowHost<'a> {
    fake: &'a Fake,
    slow_slot: u32,
    asked: AtomicBool,
    let_go: Mutex<bool>,
    changed: Condvar,
}

impl<'a> SlowHost<'a> {
    fn new(fake: &'a Fake, slow_slot: u32) -> Self {
        Self {
            fake,
            slow_slot,
            asked: AtomicBool::new(false),
            let_go: Mutex::new(false),
            changed: Condvar::new(),
        }
    }

    fn answer(&self) {
        *self.let_go.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.changed.notify_all();
    }
}

impl SlotHost for SlowHost<'_> {
    fn slot(&self, slot: u32, left: Option<Duration>) -> Result<SlotAnswer, NoAnswer> {
        if slot == self.slow_slot {
            self.asked.store(true, Ordering::SeqCst);
            let mut let_go = self.let_go.lock().unwrap_or_else(PoisonError::into_inner);
            while !*let_go {
                let_go = self
                    .changed
                    .wait(let_go)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
        self.fake.slot(slot, left)
    }
}

/// Whether that came true in the time. It never panics, so a test can let
/// its threads go before it fails.
fn came_true(within: Duration, what: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + within;
    while !what() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::yield_now();
    }
    true
}

/// A newer call of a slot asks the host only after the call in progress of
/// that slot is done. Here an unmount comes while a mount waits for its
/// answer: it asks after the mount, so it takes off what the mount made.
/// The host answers the mount only after the unmount stands at the lock.
#[test]
fn a_call_of_a_slot_asks_the_host_only_after_the_call_in_progress_of_that_slot() {
    let (volumes, fake) = guest();
    let slow = SlowHost::new(&fake, 0);
    let caller = Caller::default();
    let request = unmount_request(0);

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.volumes.mount(&three_places(), &slow));
        let mount_asked = came_true(Duration::from_secs(10), || {
            slow.asked.load(Ordering::SeqCst)
        });
        let unmount = scope.spawn(|| {
            caller.starts();
            volumes.unmount(&request)
        });
        let unmount_waits = came_true(Duration::from_secs(10), || {
            unmount.is_finished() || caller.stands_at_a_lock()
        }) && caller.stands_at_a_lock();
        // The fake is asked for slot 0 by the unmount, or by the slow host
        // when it answers. Before the answer it can only be the unmount.
        let asked_early = came_true(Duration::from_millis(300), || !fake.state().asks.is_empty());
        slow.answer();
        let woken = came_true(Duration::from_secs(10), || unmount.is_finished());
        if !woken {
            // Lets the thread go, so the test ends and can say what failed.
            volumes.volumes.slots.freed.notify_all();
        }

        assert!(mount_asked, "the mount did not ask the host in ten seconds");
        assert!(unmount_waits, "the unmount did not come to wait at a lock");
        assert!(
            !asked_early,
            "the unmount asked while the mount was in progress"
        );
        assert!(woken, "the end of the mount did not wake the unmount");
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
        assert_eq!(unmount.join().ok(), Some(Ok(())), "the unmount after it");
    });

    assert_eq!(fake.state().asks, [0, 0]);
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// The host may be slow to answer for one slot. A call of another slot does
/// not wait for it, whether the call that waits is a mount or an unmount.
#[test]
fn a_call_of_another_slot_does_not_wait_for_an_answer_of_the_host() {
    for (row, first_is_a_mount, mounts_at_the_end) in
        [("a mount", true, 4), ("an unmount", false, 2)]
    {
        let (volumes, fake) = guest();
        let slow = SlowHost::new(&fake, 0);
        let second = mount_of(1, SECOND, vec![root_at(MODELS)]);

        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                if first_is_a_mount {
                    volumes
                        .volumes
                        .mount(&write_first(), &slow)
                        .map_err(|error| error.failure())
                } else {
                    volumes
                        .volumes
                        .unmount(&unmount_request(0), &slow)
                        .map_err(|error| error.failure())
                }
            });
            let first_asked = came_true(Duration::from_secs(10), || {
                slow.asked.load(Ordering::SeqCst)
            });
            let other = scope.spawn(|| volumes.mount(&second));
            let other_done = came_true(Duration::from_secs(10), || other.is_finished());
            let mounted_meanwhile = fake.mount_table().len();
            slow.answer();

            assert!(
                first_asked,
                "{row} of slot 0 did not ask the host in ten seconds"
            );
            assert!(
                other_done,
                "a call of slot 1 waited for the answer to {row} of slot 0"
            );
            assert_eq!(mounted_meanwhile, 2, "the mounts of slot 1 alone, {row}");
            assert_eq!(
                other.join().ok(),
                Some(Ok(())),
                "the mount of slot 1, {row}"
            );
            assert_eq!(first.join().ok(), Some(Ok(())), "{row} of slot 0");
        });

        assert_eq!(fake.mount_table().len(), mounts_at_the_end, "{row}");
    }
}

/// The time each call of these tests has. It runs on a clock that stands
/// still until the test moves it, so no thread has to be quick. It is short,
/// since a call that waits at a lock looks at the clock again only after it.
const SHORT: Duration = Duration::from_millis(50);

/// A clock that moves only when the test moves it, and that keeps how long
/// each wait at a lock was to be.
struct ManualClock {
    start: Instant,
    moved: Mutex<Duration>,
    waits: Mutex<Vec<Duration>>,
}

impl ManualClock {
    /// Gives these volumes a clock that stands still.
    fn of<S: VolumeSystem>(volumes: &mut Volumes<S>) -> Arc<Self> {
        let clock = Arc::new(Self {
            start: Instant::now(),
            moved: Mutex::new(Duration::ZERO),
            waits: Mutex::new(Vec::new()),
        });
        volumes.clock = clock.clone();
        clock
    }

    fn move_on(&self, by: Duration) {
        *self.moved.lock().unwrap_or_else(PoisonError::into_inner) += by;
    }

    /// How long the first wait at a lock was to be, once there is one.
    fn first_wait(&self) -> Option<Duration> {
        let waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
        waits.first().copied()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.start + *self.moved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_at<'a>(
        &self,
        freed: &Condvar,
        held: std::sync::MutexGuard<'a, BTreeSet<u32>>,
        time: Duration,
    ) -> std::sync::MutexGuard<'a, BTreeSet<u32>> {
        let mut waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
        waits.push(time);
        drop(waits);
        freed
            .wait_timeout(held, time)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }
}

/// A mount whose caller gave it a time does not wait past that time, at
/// neither lock. Here a mount of slot 0 is held inside its mount call, where
/// it holds its slot and the guest. A second mount with a short time comes
/// then: one of slot 0, which waits for the slot, and one of slot 1, which
/// has its slot, asks the host and waits for the guest. Each ends while the
/// first is still held, with nothing read and nothing changed, and holds no
/// lock after it. The first mount ends as if it had been alone.
#[test]
fn a_mount_whose_time_ends_before_its_turn_mounts_nothing_and_holds_nothing() {
    for (row, slot, uuid, asks) in [
        ("at the lock of its slot", 0, FIRST, vec![0]),
        ("at the lock of the guest", 1, SECOND, vec![0, 1]),
    ] {
        let (mut volumes, fake) = guest();
        let clock = ManualClock::of(&mut volumes.volumes);
        fake.hold_mount_calls();
        let late = mount_within(SHORT, slot, uuid, "/mnt/late");

        std::thread::scope(|scope| {
            let mount = scope.spawn(|| volumes.mount(&three_places()));
            let mount_held = fake.a_mount_call_is_held();
            let before = (fake.reads(), fake.changes());
            let second = scope.spawn(|| volumes.mount(&late));
            let waited = came_true(Duration::from_secs(10), || clock.first_wait().is_some());
            clock.move_on(SHORT);
            let ended = came_true(Duration::from_secs(10), || second.is_finished());
            let first_inside = fake.mount_calls_inside();
            let after = (fake.reads(), fake.changes());
            let asked = fake.state().asks.clone();
            // No read here may panic: the first mount is let go only below.
            let slots_held = volumes
                .volumes
                .slots
                .held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            fake.let_mount_calls_go();
            let answer = second.join().ok();

            assert!(mount_held, "the mount did not reach its mount call, {row}");
            assert!(waited, "the second mount did not wait at a lock, {row}");
            assert_eq!(clock.first_wait(), Some(SHORT), "{row}");
            assert!(ended, "the second mount waited past its time {row}");
            assert_eq!(first_inside, 1, "the first mount is still held, {row}");
            let refused = answer
                .expect("the second mount ended")
                .expect_err("a mount whose time ended before its turn");
            assert_eq!(refused.failure(), VolumeFailure::DeadlineExceeded, "{row}");
            assert_eq!(refused.aftermath(), NOT_KNOWN, "{row}");
            assert_eq!(after, before, "the second mount read or changed, {row}");
            assert_eq!(asked, asks, "{row}");
            assert_eq!(slots_held, BTreeSet::from([0]), "the first alone, {row}");
            assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
        });

        assert_eq!(fake.mount_table(), three_places_table(), "{row}");
    }
}

/// What a check runs before it reads the guest, as the lookup of an account,
/// holds no lock: while one does not end, a mount of a slot does.
#[test]
fn a_check_whose_first_step_does_not_end_stops_no_mount() {
    let (volumes, _fake) = guest();
    let check = check_request(vec![root_at("/mnt/checked")]);
    let mount = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    let (started, is_started) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();

    std::thread::scope(|scope| {
        let checked = scope.spawn(|| {
            volumes.volumes.check_at_turn(&check, move || {
                let _ = started.send(());
                let _ = released.recv();
                Ok::<_, VolumeError>(())
            })
        });
        let runs = is_started.recv_timeout(Duration::from_secs(10)).is_ok();
        let second = scope.spawn(|| volumes.mount(&mount));
        let ended = came_true(Duration::from_secs(10), || second.is_finished());
        let _ = release.send(());

        assert!(runs, "the check did not run its first step");
        assert!(ended, "the mount waited for the check");
        assert_eq!(second.join().ok(), Some(Ok(())), "the mount");
        assert_eq!(checked.join().ok(), Some(Ok(())), "the check");
    });
}

/// A mount with a time waits for its turn as a mount without one does, and
/// mounts when its turn comes inside the time. The time here is the longest
/// that the wire carries. No clock can add it to now, so it is a time that
/// never ends, and not an error.
#[test]
fn a_mount_whose_turn_comes_inside_its_time_waits_and_mounts() {
    let (volumes, fake) = guest();
    fake.hold_mount_calls();
    let longest = Duration::from_secs(i64::MAX.unsigned_abs());
    let second = mount_within(longest, 1, SECOND, "/mnt/two");

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.mount(&three_places()));
        let mount_held = fake.a_mount_call_is_held();
        let reads = fake.reads();
        let other = scope.spawn(|| volumes.mount(&second));
        let other_asked = came_true(Duration::from_secs(10), || fake.state().asks == [0, 1]);
        // The mount is held, so a read of the guest can only be the second
        // mount's, and an end of it can only be one that gave up.
        let did_not_wait = came_true(MUST_NOT_COME, || {
            other.is_finished() || fake.reads() != reads
        });
        fake.let_mount_calls_go();

        assert!(mount_held, "the mount did not reach its mount call");
        assert!(other_asked, "the second mount did not ask the host");
        assert!(!did_not_wait, "the second mount did not wait for its turn");
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
        assert_eq!(other.join().ok(), Some(Ok(())), "the mount after it");
    });

    let mut table = three_places_table().to_vec();
    table.push(entry_of("/run/space-volumes/1", 32, "/", false));
    table.push(entry_of("/mnt/two", 32, "/", false));
    assert_eq!(fake.mount_table(), table);
}

/// The time of a mount runs while the host is asked. Here the host answers
/// after the time has ended. Both locks are free then, and the mount still
/// starts nothing: it reads nothing of the guest and changes nothing.
#[test]
fn a_mount_whose_host_answers_after_its_time_mounts_nothing() {
    let (mut volumes, fake) = guest();
    let clock = ManualClock::of(&mut volumes.volumes);
    let slow = SlowHost::new(&fake, 0);
    let request = mount_within(SHORT, 0, FIRST, PATH);

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.volumes.mount(&request, &slow));
        let asked = came_true(Duration::from_secs(10), || {
            slow.asked.load(Ordering::SeqCst)
        });
        clock.move_on(SHORT);
        slow.answer();
        let answer = mount.join().ok();

        assert!(asked, "the mount did not ask the host in ten seconds");
        let refused = answer
            .expect("the mount ended")
            .expect_err("a mount whose host answered after its time");
        assert_eq!(refused.failure(), VolumeFailure::DeadlineExceeded);
        assert_eq!(refused.aftermath(), NOT_KNOWN);
    });

    assert_eq!(fake.state().asks, [0]);
    assert_eq!(fake.reads(), 0);
    assert_eq!(fake.changes(), NO_CHANGE);
    // The host is given what was left of the time: all of it, here.
    assert_eq!(fake.state().asked_for.last(), Some(&Some(SHORT)));
}

/// A mount that has its turn is not cut at the end of its time: a mount
/// that stopped half way would leave what an unmount has to find. Here the
/// mount is held inside its mount call until its time has ended. It then
/// runs to its end and answers that the volume is mounted.
#[test]
fn a_mount_that_has_its_turn_runs_to_its_end_past_its_time() {
    let (mut volumes, fake) = guest();
    let clock = ManualClock::of(&mut volumes.volumes);
    fake.hold_mount_calls();
    let request = mount_within(SHORT, 0, FIRST, PATH);

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.mount(&request));
        let mount_held = fake.a_mount_call_is_held();
        clock.move_on(SHORT);
        fake.let_mount_calls_go();

        assert!(mount_held, "the mount did not reach its mount call");
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount past its time");
    });

    assert_eq!(fake.mount_table(), [entry(BASE, "/"), entry(PATH, "/")]);
}

/// A check whose caller gave it a time does not wait past that time. Here a
/// mount is held inside its mount call, where it holds the guest, and a
/// check with a short time comes then. It ends while the mount is still
/// held, and has read nothing. With the guest free again, a check with a
/// time has its turn and answers as a check without one.
#[test]
fn a_check_whose_time_ends_before_its_turn_reads_nothing() {
    let (mut volumes, fake) = guest();
    let clock = ManualClock::of(&mut volumes.volumes);
    fake.hold_mount_calls();
    let late = check_within(SHORT, "/mnt/late");

    std::thread::scope(|scope| {
        let mount = scope.spawn(|| volumes.mount(&three_places()));
        let mount_held = fake.a_mount_call_is_held();
        let before = (fake.reads(), fake.changes());
        let check = scope.spawn(|| volumes.check(&late).map_err(|error| error.failure()));
        let waited = came_true(Duration::from_secs(10), || clock.first_wait().is_some());
        clock.move_on(SHORT);
        let ended = came_true(Duration::from_secs(10), || check.is_finished());
        let mount_inside = fake.mount_calls_inside();
        let after = (fake.reads(), fake.changes());
        fake.let_mount_calls_go();
        let answer = check.join().ok();

        assert!(mount_held, "the mount did not reach its mount call");
        assert!(waited, "the check did not wait for its turn");
        assert_eq!(clock.first_wait(), Some(SHORT));
        assert!(ended, "the check waited past its time");
        assert_eq!(mount_inside, 1, "the mount is still held");
        assert_eq!(answer, Some(Err(VolumeFailure::DeadlineExceeded)));
        assert_eq!(after, before, "the check read or changed");
        assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
    });

    let reads = fake.reads();
    let in_time = check_within(SHORT, "/mnt/late");
    assert_eq!(
        volumes.check(&in_time).map_err(|error| error.failure()),
        Ok(())
    );
    assert!(fake.reads() > reads, "the check in its time read the guest");
    assert_eq!(fake.mount_table(), three_places_table());
}

/// An unmount whose caller gave it a time does not wait past that time, at
/// neither lock. Here the volume of slot 1 is mounted, and a mount of slot 0
/// is held inside its mount call, where it holds its slot and the guest. An
/// unmount with a short time comes then: one of slot 0, which waits for the
/// slot, and one of slot 1, which has its slot, asks the host and waits for
/// the guest. Each ends while the mount is still held, with nothing read and
/// nothing taken off, and holds no lock after it.
#[test]
fn an_unmount_whose_time_ends_before_its_turn_takes_nothing_off_and_holds_nothing() {
    for (row, slot, asks) in [
        ("at the lock of its slot", 0, vec![1, 0]),
        ("at the lock of the guest", 1, vec![1, 0, 1]),
    ] {
        let (mut volumes, fake) = guest();
        let clock = ManualClock::of(&mut volumes.volumes);
        let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
        assert_eq!(volumes.mount(&second), Ok(()));
        fake.hold_mount_calls();
        let late = unmount_within(SHORT, slot);

        std::thread::scope(|scope| {
            let mount = scope.spawn(|| volumes.mount(&three_places()));
            let mount_held = fake.a_mount_call_is_held();
            let before = (fake.reads(), fake.changes());
            let unmount = scope.spawn(|| volumes.unmount(&late).map_err(|error| error.failure()));
            let waited = came_true(Duration::from_secs(10), || clock.first_wait().is_some());
            clock.move_on(SHORT);
            let ended = came_true(Duration::from_secs(10), || unmount.is_finished());
            let mount_inside = fake.mount_calls_inside();
            let after = (fake.reads(), fake.changes());
            let asked = fake.state().asks.clone();
            // No read here may panic: the mount is let go only below.
            let slots_held = volumes
                .volumes
                .slots
                .held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            fake.let_mount_calls_go();
            let answer = unmount.join().ok();

            assert!(mount_held, "the mount did not reach its mount call, {row}");
            assert!(waited, "the unmount did not wait at a lock, {row}");
            assert_eq!(clock.first_wait(), Some(SHORT), "{row}");
            assert!(ended, "the unmount waited past its time {row}");
            assert_eq!(mount_inside, 1, "the mount is still held, {row}");
            assert_eq!(answer, Some(Err(VolumeFailure::DeadlineExceeded)), "{row}");
            assert_eq!(after, before, "the unmount read or changed, {row}");
            assert_eq!(asked, asks, "{row}");
            assert_eq!(slots_held, BTreeSet::from([0]), "the mount alone, {row}");
            assert_eq!(mount.join().ok(), Some(Ok(())), "the mount in progress");
        });

        let mut table = vec![
            entry_of("/run/space-volumes/1", 32, "/", false),
            entry_of("/mnt/two", 32, "/", false),
        ];
        table.extend(three_places_table());
        assert_eq!(fake.mount_table(), table, "{row}");
    }
}

/// The time of an unmount runs while the host is asked. Here the host
/// answers after the time has ended. Both locks are free then, and the
/// unmount still starts nothing: it reads nothing of the guest and takes
/// nothing off.
#[test]
fn an_unmount_whose_host_answers_after_its_time_takes_nothing_off() {
    let (mut volumes, fake) = guest();
    let clock = ManualClock::of(&mut volumes.volumes);
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    let before = (fake.reads(), fake.changes());
    let slow = SlowHost::new(&fake, 0);
    let request = unmount_within(SHORT, 0);

    std::thread::scope(|scope| {
        let unmount = scope.spawn(|| {
            let answer = volumes.volumes.unmount(&request, &slow);
            answer.map_err(|error| error.failure())
        });
        let asked = came_true(Duration::from_secs(10), || {
            slow.asked.load(Ordering::SeqCst)
        });
        clock.move_on(SHORT);
        slow.answer();
        let answer = unmount.join().ok();

        assert!(asked, "the unmount did not ask the host in ten seconds");
        assert_eq!(answer, Some(Err(VolumeFailure::DeadlineExceeded)));
    });

    assert_eq!((fake.reads(), fake.changes()), before);
    assert_eq!(fake.mount_table(), three_places_table());
    // The host is given what was left of the time: all of it, here.
    assert_eq!(fake.state().asked_for.last(), Some(&Some(SHORT)));
}

/// An unmount that has its turn is not cut at the end of its time: one that
/// stopped half way would leave a part of the volume mounted. Here the
/// unmount is held inside its first unmount call until its time has ended.
/// It then runs to its end and answers that every mount is off.
#[test]
fn an_unmount_that_has_its_turn_runs_to_its_end_past_its_time() {
    let (mut volumes, fake) = guest();
    let clock = ManualClock::of(&mut volumes.volumes);
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.hold_unmount_calls();
    let request = unmount_within(SHORT, 0);

    std::thread::scope(|scope| {
        let unmount = scope.spawn(|| volumes.unmount(&request));
        let unmount_held = fake.an_unmount_call_is_held();
        clock.move_on(SHORT);
        fake.let_unmount_calls_go();

        assert!(unmount_held, "the unmount did not reach its unmount call");
        assert_eq!(
            unmount.join().ok(),
            Some(Ok(())),
            "the unmount past its time"
        );
    });

    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// A slot keeps its lock only while a call of it runs, also when the call
/// dies, so a caller cannot grow the guest by naming many slots and a dead
/// call does not shut its slot.
#[test]
fn a_slot_with_no_call_in_progress_holds_no_lock() {
    let (volumes, fake) = guest();
    let held = || volumes.volumes.slots.held.lock().unwrap().clone();

    // Each check comes before the next call of the same slot: a slot that
    // kept its lock would stop that call for good.
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    assert_eq!(held(), BTreeSet::new(), "after a call that was done");
    let no_disk = volumes.unmount(&unmount_request(7)).unwrap_err();
    assert_eq!(no_disk.failure(), VolumeFailure::DeviceNotFound);
    fake.state().host_says.insert(1, Err(NoAnswer));
    let unconfirmed = volumes.unmount(&unmount_request(1)).unwrap_err();
    assert_eq!(unconfirmed.failure(), VolumeFailure::SlotUnconfirmed);
    assert_eq!(held(), BTreeSet::new(), "after calls that were refused");

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    // A mount of slot 0 of the attachment of that unmount is refused, so the
    // call that dies and the call after it are of slot 1.
    fake.state().host_says.remove(&1);
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    fake.state().dies_after = Some(fake.changes().len() + 1);
    catch_unwind(AssertUnwindSafe(|| volumes.mount(&second))).unwrap_err();
    fake.state().dies_after = None;
    assert_eq!(held(), BTreeSet::new(), "after a call that died");
    assert_eq!(volumes.mount(&second), Ok(()), "the slot is open");
}

/// A mount answers "done" only for a path that shows the volume, as its
/// repeat tests it. Here another mounts a device on the directory above the
/// path right after the bind onto it: the table has the row of the bind, and
/// the path leads into the other mount. The call fails and its undo runs.
/// The bind is under the other mount, so the undo cannot take it off; it
/// stays, and with it the mount at the base. The answer says that a path was
/// bound and that the undo is not complete. The repeat is refused because
/// its attachment ended, and a mount of a new attachment is refused for the
/// path.
#[test]
fn a_mount_whose_path_another_mount_hides_right_after_the_bind_is_not_confirmed() {
    let (volumes, fake) = guest();
    fake.fault(Fault::CoveredAfterBind(PathBuf::from("/mnt")));

    let error = volumes.mount(&write_first()).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::MountFailed);
    assert_eq!(error.message(), "the volume mount could not be confirmed");
    assert_eq!(error.aftermath(), aftermath(true, false));
    let over_the_path = MountEntry {
        id: 0,
        path: PathBuf::from("/mnt"),
        device: OTHER_DEVICE,
        root: PathBuf::from("/"),
        read_only: false,
    };
    assert_eq!(
        fake.mount_table(),
        [entry(BASE, "/"), entry(PATH, "/"), over_the_path]
    );
    let unmounts: Vec<Change> = fake
        .changes()
        .into_iter()
        .filter(|change| matches!(change, Change::Unmount(_)))
        .collect();
    assert_eq!(
        unmounts, NO_CHANGE,
        "the undo took off a mount it does not reach"
    );

    let repeat = volumes.mount(&write_first()).unwrap_err();
    assert_eq!(repeat.failure(), VolumeFailure::AttachmentEnded);

    fake.state()
        .host_says
        .insert(0, Ok(Some(holds(VOLUME_ID, 2))));
    let newer = mount_of_attachment(2, 0, FIRST, vec![root_at(PATH)]);
    let newer = volumes.mount(&newer).unwrap_err();
    assert_eq!(newer.failure(), VolumeFailure::PathIsMountPoint);
}

/// Each row is a failure after every test passed and before the device is
/// mounted. Nothing is mounted, no unmount is called, and each directory the
/// call made for a path of the request stays.
#[test]
fn a_mount_that_fails_before_the_device_is_mounted_unmounts_nothing_and_keeps_the_paths_it_made() {
    let to_the_base = three_places_to_the_base();
    let rows = [
        (
            "the second path cannot be made",
            Fault::MakeFolder,
            1,
            "the mount path could not be made",
        ),
        (
            "another fills the path while the guest makes it",
            Fault::MadeFolderIsUsed,
            1,
            "the mount path changed while the guest made it",
        ),
        (
            "the base cannot be made",
            Fault::PrivateFolder,
            3,
            "the base of the slot could not be made",
        ),
        (
            "the mount call fails",
            Fault::Mount,
            4,
            "the volume could not be mounted",
        ),
    ];
    for (name, fault, changes, message) in rows {
        let (volumes, fake) = guest();
        // The first path is there, so the first directory to make is the
        // second path.
        fake.path(PATH, At::Empty);
        fake.fault(fault);

        let error = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::MountFailed, "{name}");
        assert_eq!(error.message(), message, "{name}");
        assert_eq!(error.aftermath(), aftermath(false, true), "{name}");
        assert_eq!(
            Some(fake.changes().as_slice()),
            to_the_base.get(1..=changes),
            "{name}"
        );
        assert_eq!(fake.mount_table(), NO_MOUNT, "{name}");
    }

    let (volumes, fake) = guest();
    fake.fault(Fault::Mount);
    volumes.mount(&three_places()).unwrap_err();
    assert_eq!(
        fake.folders(),
        [CACHE, PATH, MODELS].map(PathBuf::from),
        "a directory made for a path stays"
    );
}

/// Each row is a failure after the device is mounted and before the first
/// bind. The guest is as before: no mount of the device, and no directory
/// in the volume that the call made. SPACE gave the workload no way to the
/// disk, and the answer says so.
#[test]
fn a_mount_that_fails_before_its_first_bind_leaves_the_guest_as_before() {
    type Arrange = fn(&Fake);
    let unmount_base = [unmount_change(BASE)];
    let rows: [(&str, Arrange, VolumeFailure, &str, &[Change]); 7] = [
        (
            "the mount is not in the mount table",
            |fake| fake.fault(Fault::MountLandsNowhere),
            VolumeFailure::MountFailed,
            "the volume mount could not be confirmed",
            &[],
        ),
        (
            "another device is at the base after the mount",
            |fake| fake.fault(Fault::AnotherDeviceLands),
            VolumeFailure::MountFailed,
            "the volume mount could not be confirmed",
            &[],
        ),
        (
            "the device is mounted and not for writing",
            |fake| fake.fault(Fault::MountLandsReadOnly),
            VolumeFailure::MountFailed,
            "the volume mount could not be confirmed",
            &unmount_base,
        ),
        (
            "the mount table cannot be read after the mount",
            |fake| fake.fault(Fault::MountsRead(2)),
            VolumeFailure::MountFailed,
            "the mount table could not be read after the mount",
            &unmount_base,
        ),
        (
            "the mounted volume cannot be opened",
            |fake| fake.fault(Fault::MountedRoot),
            VolumeFailure::MountFailed,
            "the mounted volume could not be opened",
            &unmount_base,
        ),
        (
            "a directory of the volume cannot be read",
            |fake| fake.fault(Fault::FolderBelow),
            VolumeFailure::MountFailed,
            "the subpath could not be read or made",
            &unmount_base,
        ),
        (
            "a subpath is a file of the volume",
            |fake| fake.inside("vdb", "models", Inside::File),
            VolumeFailure::SubpathNotDirectory,
            "the subpath, or a part of it, is not a directory of the volume",
            &unmount_base,
        ),
    ];
    for (name, arrange, failure, message, undo) in rows {
        let (volumes, fake) = guest();
        arrange(&fake);

        let error = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(error.failure(), failure, "{name}");
        assert_eq!(error.message(), message, "{name}");
        assert_eq!(error.aftermath(), aftermath(false, true), "{name}");
        let mut expected = three_places_to_the_base();
        expected.extend_from_slice(undo);
        assert_eq!(fake.changes(), expected, "{name}");
        assert_eq!(mounts_of_the_first_volume(&fake), NO_MOUNT, "{name}");
        assert_eq!(fake.folders_inside("vdb"), Vec::<PathBuf>::new(), "{name}");
    }
}

/// The guest removes a directory only inside the volume, only one this call
/// made, only when it is empty, the innermost first, and before the volume
/// is unmounted.
#[test]
fn a_mount_that_fails_before_its_first_bind_removes_the_directories_it_made_in_the_volume() {
    let (volumes, fake) = guest();
    fake.inside("vdb", "models", Inside::Folder);
    fake.inside("vdb", "cache", Inside::File);
    let request = mount_of(
        0,
        FIRST,
        vec![
            directory_at(MODELS, "models/v1/weights"),
            directory_at(CACHE, "cache"),
        ],
    );

    let error = volumes.mount(&request).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::SubpathNotDirectory);
    assert_eq!(error.aftermath(), aftermath(false, true));
    assert_eq!(
        fake.changes().get(4..),
        Some(
            [
                make_below("models/v1"),
                make_below("models/v1/weights"),
                remove_below("models/v1/weights"),
                remove_below("models/v1"),
                unmount_change(BASE),
            ]
            .as_slice()
        )
    );
    assert_eq!(fake.folders_inside("vdb"), [PathBuf::from("models")]);
}

/// The call that makes the directories fails after it made them.
#[test]
fn a_directory_made_in_the_volume_by_a_call_that_then_fails_is_removed() {
    let (volumes, fake) = guest();
    fake.fault(Fault::FolderBelowAfterMaking);

    let error = volumes.mount(&three_places()).unwrap_err();

    assert_eq!(error.message(), "the subpath could not be read or made");
    let mut expected = three_places_to_the_base();
    expected.extend([
        make_below("models"),
        make_below("models/v1"),
        remove_below("models/v1"),
        remove_below("models"),
        unmount_change(BASE),
    ]);
    assert_eq!(fake.changes(), expected);
}

/// A directory that cannot be removed, or that is not empty by then, stays
/// in the volume. The answer is still the failure of the mount, and the undo
/// is complete: no mount of the device is left.
#[test]
fn a_directory_in_the_volume_that_cannot_be_removed_stays_and_the_mount_failure_is_the_answer() {
    let (volumes, fake) = guest();
    fake.inside("vdb", "cache", Inside::File);
    fake.fault(Fault::RemoveBelow);

    let error = volumes.mount(&three_places()).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::SubpathNotDirectory);
    assert_eq!(error.aftermath(), aftermath(false, true));
    assert_eq!(
        fake.folders_inside("vdb"),
        ["models", "models/v1"].map(PathBuf::from)
    );
    assert_eq!(mounts_of_the_first_volume(&fake), NO_MOUNT);
}

/// Each row is a failure at or after the first bind call. Every mount of the
/// device is taken off, the last made first. The answer says that a path was
/// bound though the undo is complete, and no directory is removed.
#[test]
fn a_mount_that_fails_after_its_first_bind_call_says_a_path_was_bound_and_the_undo_complete() {
    type Arrange = fn(&Fake);
    let rows: [(&str, Arrange, &str, usize, &[&str]); 5] = [
        (
            "the first bind fails",
            |fake| fake.fault(Fault::Bind(PathBuf::from(PATH))),
            "a path could not be bound to the volume",
            1,
            &[BASE],
        ),
        (
            "the second bind of three fails",
            |fake| fake.fault(Fault::Bind(PathBuf::from(MODELS))),
            "a path could not be bound to the volume",
            2,
            &[PATH, BASE],
        ),
        (
            "the last bind fails",
            |fake| fake.fault(Fault::Bind(PathBuf::from(CACHE))),
            "a path could not be bound to the volume",
            3,
            &[MODELS, PATH, BASE],
        ),
        (
            "the binds are not in the mount table",
            |fake| fake.fault(Fault::BindLandsNowhere),
            "the volume mount could not be confirmed",
            3,
            &[BASE],
        ),
        (
            "the mount table cannot be read after the binds",
            |fake| fake.fault(Fault::MountsRead(3)),
            "the mount table could not be read after the binds",
            3,
            &[CACHE, MODELS, PATH, BASE],
        ),
    ];
    for (name, arrange, message, binds, unmounts) in rows {
        let (volumes, fake) = guest();
        arrange(&fake);

        let error = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::MountFailed, "{name}");
        assert_eq!(error.message(), message, "{name}");
        assert_eq!(error.aftermath(), aftermath(true, true), "{name}");
        let mut expected = three_places_changes();
        expected.truncate(8 + binds);
        expected.extend(unmounts.iter().map(|path| unmount_change(path)));
        assert_eq!(fake.changes(), expected, "{name}");
        assert_eq!(fake.mount_table(), NO_MOUNT, "{name}");
        assert_eq!(
            fake.folders_inside("vdb"),
            ["cache", "models", "models/v1"].map(PathBuf::from),
            "{name}"
        );
    }
}

/// The undo takes every mount of the device off, and something in the guest
/// still holds the device or the guest cannot ask. The undo is then not
/// complete, as an unmount of that device is not done.
#[test]
fn a_mount_that_fails_after_a_bind_while_the_device_is_held_says_the_undo_is_not_complete() {
    for fault in [Fault::DeviceHeld, Fault::DeviceOpen] {
        let (volumes, fake) = guest();
        fake.fault(Fault::Bind(PathBuf::from(CACHE)));
        fake.fault(fault.clone());

        let error = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::MountFailed, "{fault:?}");
        assert_eq!(
            error.message(),
            "a path could not be bound to the volume",
            "{fault:?}"
        );
        assert_eq!(error.aftermath(), aftermath(true, false), "{fault:?}");
        assert_eq!(fake.mount_table(), NO_MOUNT, "{fault:?}");
    }
}

/// A mount that the guest had to undo ends its attachment, whether the undo
/// is complete or not, and also when the failure came before the first bind.
/// The guest refuses that attachment by name though the host still says that
/// the volume may be mounted: the refused call reads nothing and changes
/// nothing. It takes the unmount of that attachment, and a mount of a new
/// one. The old one stays refused after the new one was mounted and
/// unmounted.
#[test]
fn a_mount_of_an_attachment_whose_mount_was_undone_is_refused_and_a_new_attachment_is_taken() {
    type Arrange = fn(&Fake);
    let rows: [(&str, Arrange, VolumeMountAftermath); 3] = [
        (
            "the undo is complete",
            |fake| fake.fault(Fault::Bind(PathBuf::from(PATH))),
            aftermath(true, true),
        ),
        (
            "the undo is not complete",
            |fake| {
                fake.fault(Fault::Bind(PathBuf::from(PATH)));
                fake.fault(Fault::DeviceHeld);
            },
            aftermath(true, false),
        ),
        (
            "the failure is before the first bind",
            |fake| fake.fault(Fault::MountsRead(2)),
            aftermath(false, true),
        ),
    ];
    let ended = |volumes: &Asked, fake: &Fake, row: &str| {
        let (changes, reads) = (fake.changes(), fake.reads());
        let refused = volumes.mount(&write_first()).unwrap_err();
        assert_eq!(
            refused.failure().as_str(),
            "volume-attachment-ended",
            "{row}"
        );
        assert!(refused.message().contains("new attachment id"), "{row}");
        assert_eq!(refused.aftermath(), NOT_KNOWN, "{row}");
        assert_eq!(fake.changes(), changes, "{row}");
        assert_eq!(fake.reads(), reads, "{row}");
    };
    for (row, arrange, left) in rows {
        let (volumes, fake) = guest();
        arrange(&fake);
        let undone = volumes.mount(&write_first()).unwrap_err();
        assert_eq!(undone.failure(), VolumeFailure::MountFailed, "{row}");
        assert_eq!(undone.aftermath(), left, "{row}");
        fake.state().faults.clear();

        ended(&volumes, &fake, row);
        ended(&volumes, &fake, row);
        assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()), "{row}");
        ended(&volumes, &fake, row);

        fake.state()
            .host_says
            .insert(0, Ok(Some(holds(VOLUME_ID, 2))));
        let newer = mount_of_attachment(2, 0, FIRST, vec![root_at(PATH)]);
        assert_eq!(volumes.mount(&newer), Ok(()), "{row}");
        assert_eq!(
            fake.mount_table(),
            [entry(BASE, "/"), entry(PATH, "/")],
            "{row}"
        );
        let newer = validate_unmount_volume(UnmountVolumeRequest {
            slot: 0,
            volume_id: VOLUME_ID.to_owned(),
            vm_run_id: VM_RUN_ID.to_owned(),
            attachment_id: attachment(2),
            time_left: None,
        })
        .unwrap();
        assert_eq!(volumes.unmount(&newer), Ok(()), "{row}");

        // A host that names the old attachment again does not bring it back.
        fake.state().host_says.remove(&0);
        ended(&volumes, &fake, row);
        assert_eq!(fake.mount_table(), NO_MOUNT, "{row}");
    }
}

/// A mount that failed before the guest mounted the device undid nothing, so
/// the same attachment may be mounted by the next call.
#[test]
fn a_mount_that_failed_before_the_device_was_mounted_does_not_end_its_attachment() {
    for fault in [Fault::MountsRead(1), Fault::Mount] {
        let (volumes, fake) = guest();
        fake.fault(fault.clone());
        volumes.mount(&write_first()).unwrap_err();
        assert_eq!(fake.mount_table(), NO_MOUNT, "{fault:?}");
        fake.state().faults.clear();

        assert_eq!(volumes.mount(&write_first()), Ok(()), "{fault:?}");
    }
}

/// Each row keeps a mount of the device in the guest after a failed bind.
/// The answer is the failure of the mount, never a reason of an unmount, and
/// it says that the undo is not complete. The other paths are taken off, and
/// the mount at the base stays with a path that stays.
#[test]
fn a_mount_of_the_device_that_cannot_be_taken_off_stays_and_the_undo_is_not_complete() {
    type Arrange = fn(&Fake);
    let rows: [(&str, Arrange, &[&str], &[MountEntry]); 4] = [
        (
            "a path that is in use",
            |fake| fake.fault(Fault::Busy(PathBuf::from(PATH))),
            &[MODELS, PATH],
            &[entry(BASE, "/"), entry(PATH, "/")],
        ),
        (
            "an unmount that fails",
            |fake| fake.fault(Fault::Unmount),
            &[MODELS, PATH],
            &[
                entry(BASE, "/"),
                entry(PATH, "/"),
                entry(MODELS, "/models/v1"),
            ],
        ),
        (
            "a mount table that cannot be read for the undo",
            |fake| fake.fault(Fault::MountsRead(3)),
            &[],
            &[
                entry(BASE, "/"),
                entry(PATH, "/"),
                entry(MODELS, "/models/v1"),
            ],
        ),
        (
            "a mount table that cannot be read after the undo",
            |fake| fake.fault(Fault::MountsRead(4)),
            &[MODELS, PATH, BASE],
            &[],
        ),
    ];
    for (name, arrange, unmounts, left) in rows {
        let (volumes, fake) = guest();
        fake.fault(Fault::Bind(PathBuf::from(CACHE)));
        arrange(&fake);

        let error = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::MountFailed, "{name}");
        assert_eq!(
            error.message(),
            "a path could not be bound to the volume",
            "{name}"
        );
        assert_eq!(error.aftermath(), aftermath(true, false), "{name}");
        let mut expected = three_places_changes();
        expected.extend(unmounts.iter().map(|path| unmount_change(path)));
        assert_eq!(fake.changes(), expected, "{name}");
        assert_eq!(fake.mount_table(), left, "{name}");
    }
}

/// One call makes the paths of a volume. Each row has a mount of the first
/// volume's device beside the base, and a request with a path that does not
/// show the volume. The mount is refused. Nothing is made, mounted or taken
/// off. With the device at the base of its slot the answer says that a path
/// shows the device and that the guest holds a mount of it, also while the
/// disk of another slot is at a path and at no base. With no mount at the
/// base the answer gives neither fact.
#[test]
fn a_mount_with_a_path_the_mounted_volume_does_not_show_is_refused_and_changes_nothing() {
    type Arrange = fn(&Asked, &Fake);
    let mounted_at_one_path: Arrange = |volumes, _| {
        assert_eq!(volumes.mount(&write_first()), Ok(()));
    };
    let at_its_base = aftermath(true, false);
    let rows: [(&str, Arrange, VolumeMount, VolumeMountAftermath); 6] = [
        (
            "one path more than an earlier call mounted",
            mounted_at_one_path,
            three_places(),
            at_its_base,
        ),
        (
            "another path than an earlier call mounted",
            mounted_at_one_path,
            mount_of(0, FIRST, vec![directory_at(MODELS, "models")]),
            at_its_base,
        ),
        (
            "an empty directory at the path that is new",
            |volumes, fake| {
                assert_eq!(volumes.mount(&write_first()), Ok(()));
                fake.path(MODELS, At::Empty);
            },
            mount_of(0, FIRST, vec![directory_at(MODELS, "models")]),
            at_its_base,
        ),
        (
            "one path more, and the disk of another slot at a path and at no base",
            |volumes, fake| {
                assert_eq!(volumes.mount(&write_first()), Ok(()));
                fake.mounted("/mnt/two", "vdc", "/", false);
            },
            three_places(),
            at_its_base,
        ),
        (
            "a bind of the volume that the guest finds and no mount at the base",
            |_, fake| fake.mounted(PATH, "vdb", "/", false),
            three_places(),
            NOT_KNOWN,
        ),
        (
            "a mount of the volume under a mount of another device",
            |_, fake| {
                fake.mounted("/mnt/old", "vdb", "/", false);
                fake.mounted("/mnt/old", "tmpfs", "/", false);
            },
            write_first(),
            NOT_KNOWN,
        ),
    ];

    for (name, arrange, request, facts) in rows {
        let (volumes, fake) = guest();
        arrange(&volumes, &fake);
        let (changes, mounts) = (fake.changes(), fake.mount_table());
        let (folders, inside) = (fake.folders(), fake.folders_inside("vdb"));

        let error = volumes.mount(&request).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::PathsMismatch, "{name}");
        assert_eq!(
            error.message(),
            "the volume is mounted already, and a path of the request does not show it",
            "{name}"
        );
        assert_eq!(error.aftermath(), facts, "{name}");
        assert_eq!(fake.changes(), changes, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
        assert_eq!(fake.folders_inside("vdb"), inside, "{name}");
    }
}

/// Each row names only paths that show the volume already: the paths of the
/// first call in another order, and fewer paths than are mounted. The answer
/// is a success, and nothing is mounted or taken off.
#[test]
fn a_mount_that_names_only_paths_that_show_the_volume_succeeds_and_changes_nothing() {
    let rows = [
        (
            "the same paths in another order",
            vec![
                directory_at(CACHE, "cache"),
                root_at(PATH),
                directory_at(MODELS, "models/v1"),
            ],
        ),
        (
            "fewer paths than are mounted",
            vec![directory_at(MODELS, "models/v1")],
        ),
    ];
    for (name, entries) in rows {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&three_places()), Ok(()), "{name}");
        let (changes, folders) = (fake.changes(), fake.folders());

        assert_eq!(
            volumes.mount(&mount_of(0, FIRST, entries)),
            Ok(()),
            "{name}"
        );

        assert_eq!(fake.changes(), changes, "{name}");
        assert_eq!(fake.mount_table(), three_places_table(), "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
    }
}

/// A later mount on a directory above a path of the volume leaves the row of
/// the path's mount in the mount table and hides the mount: the path then
/// leads into the later mount. A repeat that names the path is refused,
/// because the path does not show the volume, and it changes nothing.
#[test]
fn a_repeat_whose_path_a_later_mount_above_it_hides_is_refused_and_changes_nothing() {
    let rows = [
        ("one path of one", write_first()),
        ("the first path of three", three_places()),
    ];
    for (name, request) in rows {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&request), Ok(()), "{name}");
        assert_eq!(volumes.mount(&request), Ok(()), "the repeat, {name}");
        fake.mounted("/mnt", "tmpfs", "/", false);
        let (changes, mounts) = (fake.changes(), fake.mount_table());
        let (folders, inside) = (fake.folders(), fake.folders_inside("vdb"));

        let error = volumes.mount(&request).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::PathIsMountPoint, "{name}");
        assert_eq!(error.aftermath(), aftermath(true, false), "{name}");
        assert_eq!(fake.changes(), changes, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
        assert_eq!(fake.folders_inside("vdb"), inside, "{name}");
    }
}

/// A mount on a directory above the path that was there before the volume's
/// mount hides nothing: the path still leads into the volume.
#[test]
fn a_repeat_whose_path_is_inside_an_older_mount_of_another_device_succeeds() {
    let (volumes, fake) = guest();
    fake.mounted("/mnt", "tmpfs", "/", false);
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    let changes = fake.changes();

    assert_eq!(volumes.mount(&three_places()), Ok(()), "the repeat");

    assert_eq!(fake.changes(), changes);
}

/// A repeat cannot say that its path shows the volume when the guest cannot
/// read which mount the path leads into. It fails and changes nothing.
#[test]
fn a_repeat_that_cannot_read_the_mount_at_its_path_fails_and_changes_nothing() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.fault(Fault::MountAt);
    let (changes, mounts) = (fake.changes(), fake.mount_table());

    let error = volumes.mount(&three_places()).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::MountFailed);
    assert_eq!(
        error.message(),
        "the mount at the mount path could not be read"
    );
    assert_eq!(error.aftermath(), aftermath(true, false));
    assert_eq!(fake.changes(), changes);
    assert_eq!(fake.mount_table(), mounts);
}

/// The agent dies right after that change of [`three_places`] in a new
/// guest; what it mounted stays. The answer is the guest as a new agent
/// finds it.
fn guest_after_the_agent_died(after: usize) -> (Asked, Fake) {
    let (volumes, fake) = guest();
    fake.state().dies_after = Some(after);
    catch_unwind(AssertUnwindSafe(|| volumes.mount(&three_places()))).unwrap_err();
    fake.state().dies_after = None;
    assert_eq!(fake.changes().len(), after);
    (Asked::new(fake.clone()), fake)
}

/// The count of changes of [`three_places`] up to the mount at the base.
const TO_THE_BASE: usize = 5;

/// A call that stopped with no path bound, or with every path bound, is
/// finished by its repeat.
#[test]
fn a_mount_that_stopped_outside_its_binds_is_finished_by_its_repeat_and_mounts_nothing_twice() {
    let rows = [
        ("after the mount at the base", TO_THE_BASE),
        ("after the last bind", 11),
    ];
    for (name, after) in rows {
        let (volumes, fake) = guest_after_the_agent_died(after);

        assert_eq!(volumes.mount(&three_places()), Ok(()), "{name}");

        assert_eq!(fake.mount_table(), three_places_table(), "{name}");
        assert_eq!(fake.changes(), three_places_changes(), "{name}");
    }
}

/// A call that stopped with some paths bound and not all is not finished by
/// its repeat. The repeat is refused, and every mount stays as the agent left
/// it.
#[test]
fn a_mount_that_stopped_between_its_binds_is_refused_at_its_repeat_and_keeps_every_mount() {
    let rows = [
        ("after the first bind", 9, 2),
        ("after the second bind", 10, 3),
    ];
    for (name, after, mounted) in rows {
        let (volumes, fake) = guest_after_the_agent_died(after);
        let (mounts, folders) = (fake.mount_table(), fake.folders());

        let error = volumes.mount(&three_places()).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::PathsMismatch, "{name}");
        assert_eq!(error.aftermath(), aftermath(true, false), "{name}");
        assert_eq!(fake.changes().len(), after, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(mounts.len(), mounted, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
    }
}

/// The repeat after the restart fails at its last bind. The undo goes by the
/// device, so it also takes off the mount at the base that the agent made
/// before it died.
#[test]
fn a_repeat_that_fails_after_a_restart_leaves_no_mount_of_the_device() {
    let (volumes, fake) = guest_after_the_agent_died(TO_THE_BASE);
    fake.fault(Fault::Bind(PathBuf::from(CACHE)));

    let error = volumes.mount(&three_places()).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::MountFailed);
    assert_eq!(error.aftermath(), aftermath(true, true));
    assert_eq!(fake.mount_table(), NO_MOUNT);
    assert_eq!(
        fake.changes().get(11..),
        Some([MODELS, PATH, BASE].map(unmount_change).as_slice())
    );
}

/// A call that ended in a panic holds nothing back from the next call.
#[test]
fn a_call_after_a_call_that_died_still_runs() {
    let (volumes, fake) = guest();
    fake.state().dies_after = Some(5);
    catch_unwind(AssertUnwindSafe(|| volumes.mount(&three_places()))).unwrap_err();
    fake.state().dies_after = None;

    assert_eq!(volumes.mount(&three_places()), Ok(()));
    assert_eq!(
        volumes
            .check(&check_request(vec![root_at("/mnt/free")]))
            .map_err(|error| error.failure()),
        Ok(())
    );
    assert_eq!(fake.mount_table(), three_places_table());
}

/// The mount of one slot is held inside its mount call. The mount of another
/// slot is taken by the host and then waits: it makes no mount call of its
/// own until the first is done.
#[test]
fn mounts_run_one_at_a_time() {
    let (volumes, fake) = guest();
    let first = mount_of(0, FIRST, vec![root_at("/mnt/one")]);
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    fake.hold_mount_calls();

    std::thread::scope(|scope| {
        let first_mount = scope.spawn(|| volumes.mount(&first));
        let first_held = fake.a_mount_call_is_held();
        let second_mount = scope.spawn(|| volumes.mount(&second));
        // The host is asked under the lock of the slot alone, so the second
        // mount is past it and stands before the lock of the guest.
        let second_taken = came_true(Duration::from_secs(10), || fake.state().asks.contains(&1));
        let ran_inside = came_true(MUST_NOT_COME, || {
            second_mount.is_finished() || fake.mount_calls_inside() > 1
        });
        fake.let_mount_calls_go();

        assert!(first_held, "the first mount did not reach its mount call");
        assert!(second_taken, "the second mount did not ask the host");
        assert!(!ran_inside, "the second mount ran inside the first");
        assert_eq!(first_mount.join().ok(), Some(Ok(())), "the first mount");
        assert_eq!(second_mount.join().ok(), Some(Ok(())), "the second mount");
    });

    assert_eq!(fake.mount_table().len(), 4);
    assert_eq!(fake.mount_calls().most_inside, 1);
}

/// The second volume at one path, beside the first volume at three.
fn two_volumes() -> (Asked, Fake, [MountEntry; 2]) {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    assert_eq!(volumes.mount(&second), Ok(()));
    let others = [
        entry_of("/run/space-volumes/1", 32, "/", false),
        entry_of("/mnt/two", 32, "/", false),
    ];
    (volumes, fake, others)
}

/// The unmount calls since the guest had that many changes.
fn unmounts_since(fake: &Fake, before: usize) -> Vec<Change> {
    fake.changes().split_off(before)
}

#[test]
fn unmount_takes_every_mount_of_the_slots_device_off_each_path_before_the_base() {
    let (volumes, fake, others) = two_volumes();
    let before = fake.changes().len();

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));

    assert_eq!(
        unmounts_since(&fake, before),
        [
            unmount_change(CACHE),
            unmount_change(MODELS),
            unmount_change(PATH),
            unmount_change(BASE),
        ]
    );
    assert_eq!(fake.mount_table(), others);
}

#[test]
fn a_repeat_of_an_unmount_succeeds_and_changes_nothing() {
    let (volumes, fake, others) = two_volumes();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    let before = fake.changes().len();

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));

    assert_eq!(unmounts_since(&fake, before), NO_CHANGE);
    assert_eq!(fake.mount_table(), others);

    let (never_mounted, fake) = guest();
    assert_eq!(never_mounted.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(fake.changes(), NO_CHANGE);
}

/// Each row changes one thing of the guest or of the request, and no unmount
/// call is made.
#[test]
fn an_unmount_that_is_refused_unmounts_nothing() {
    let rows = [
        (
            "a slot past the last disk",
            None,
            2,
            VolumeFailure::DeviceNotFound,
            "the slot has no block device in this guest",
        ),
        (
            "a mount table that cannot be read",
            Some(Fault::MountsRead(1)),
            0,
            VolumeFailure::UnmountFailed,
            "the mount table could not be read",
        ),
        (
            "block devices that cannot be listed",
            Some(Fault::Disks),
            0,
            VolumeFailure::UnmountFailed,
            "the block devices could not be read",
        ),
        (
            "a root disk that cannot be found",
            Some(Fault::Root),
            0,
            VolumeFailure::UnmountFailed,
            "the block devices could not be read",
        ),
    ];

    for (name, fault, slot, failure, message) in rows {
        let (volumes, fake, _) = two_volumes();
        let before = fake.changes().len();
        let mounts = fake.mount_table();
        if let Some(fault) = fault {
            let fault = match fault {
                Fault::MountsRead(read) => Fault::MountsRead(fake.state().table_reads + read),
                other => other,
            };
            fake.fault(fault);
        }

        let error = volumes.unmount(&unmount_request(slot)).unwrap_err();

        assert_eq!(error.failure(), failure, "{name}");
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(error.message(), message, "{name}");
    }
}

/// A change of the guest, the paths of the unmount calls it leads to, the
/// mounts of the volume that stay, and the answer.
type Kept<'a> = (
    &'a str,
    fn(&Fake),
    &'a [&'a str],
    &'a [MountEntry],
    VolumeFailure,
);

/// Each row keeps a mount of the volume in the guest. The unmount goes on
/// to the other paths of the volume, fails, and leaves the other volume. A
/// path that stays keeps the mount at the base: no unmount call is made for
/// the base then.
#[test]
fn an_unmount_that_cannot_take_a_mount_off_fails_and_keeps_that_mount() {
    let paths = [CACHE, MODELS, PATH];
    let rows: [Kept; 4] = [
        (
            "a path in use",
            |fake| fake.fault(Fault::Busy(PathBuf::from(MODELS))),
            &paths,
            &[entry(BASE, "/"), entry(MODELS, "/models/v1")],
            VolumeFailure::UnmountBusy,
        ),
        (
            "the base in use",
            |fake| fake.fault(Fault::Busy(PathBuf::from(BASE))),
            &[CACHE, MODELS, PATH, BASE],
            &[entry(BASE, "/")],
            VolumeFailure::UnmountBusy,
        ),
        (
            "a path under a mount of another device",
            |fake| fake.mounted(MODELS, "tmpfs", "/", false),
            &[CACHE, PATH],
            &[
                entry(BASE, "/"),
                entry(MODELS, "/models/v1"),
                MountEntry {
                    device: OTHER_DEVICE,
                    ..entry(MODELS, "/")
                },
            ],
            VolumeFailure::UnmountBusy,
        ),
        (
            "unmount calls that fail",
            |fake| fake.fault(Fault::Unmount),
            &paths,
            &three_places_table(),
            VolumeFailure::UnmountFailed,
        ),
    ];

    for (name, arrange, calls, left, failure) in rows {
        let (volumes, fake, others) = two_volumes();
        arrange(&fake);
        let before = fake.changes().len();

        let error = volumes.unmount(&unmount_request(0)).unwrap_err();

        assert_eq!(error.failure(), failure, "{name}");
        let calls: Vec<Change> = calls.iter().map(|path| unmount_change(path)).collect();
        assert_eq!(unmounts_since(&fake, before), calls, "{name}");
        let mut table = fake.mount_table();
        table.retain(|mount| !others.contains(mount));
        assert_eq!(table, left, "{name}");
        assert_eq!(fake.mount_table().len(), left.len() + 2, "{name}");
        assert!(!error.message().contains("/mnt"), "{name}");
    }
}

/// The unmount calls answer "done", and the table is what counts.
#[test]
fn an_unmount_fails_when_the_mount_table_cannot_be_read_after_the_unmounts() {
    let (volumes, fake, others) = two_volumes();
    let second_read = fake.state().table_reads + 2;
    fake.fault(Fault::MountsRead(second_read));

    let error = volumes.unmount(&unmount_request(0)).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::UnmountFailed);
    assert_eq!(error.message(), "the mount table could not be read");
    assert_eq!(fake.mount_table(), others);
}

/// No mount of the device is left in either row, and the disk must stay.
#[test]
fn an_unmount_fails_while_the_device_is_not_free() {
    let rows = [
        (
            Fault::DeviceHeld,
            VolumeFailure::UnmountBusy,
            "the device of the slot is still in use",
        ),
        (
            Fault::DeviceOpen,
            VolumeFailure::UnmountFailed,
            "the device of the slot could not be opened",
        ),
    ];
    for (fault, failure, message) in rows {
        let (volumes, fake, others) = two_volumes();
        fake.fault(fault.clone());

        let error = volumes.unmount(&unmount_request(0)).unwrap_err();

        assert_eq!(error.failure(), failure);
        assert_eq!(error.message(), message);
        assert_eq!(fake.mount_table(), others);

        let (never_mounted, fake) = guest();
        fake.fault(fault);
        let error = never_mounted.unmount(&unmount_request(0)).unwrap_err();
        assert_eq!(error.failure(), failure);
        assert_eq!(fake.changes(), NO_CHANGE);
    }
}

#[test]
fn a_repeat_after_an_unmount_that_failed_takes_off_what_is_left() {
    let (volumes, fake, others) = two_volumes();
    fake.fault(Fault::Busy(PathBuf::from(MODELS)));
    let error = volumes.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(error.failure(), VolumeFailure::UnmountBusy);
    fake.state().faults.clear();
    let before = fake.changes().len();

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));

    assert_eq!(
        unmounts_since(&fake, before),
        [unmount_change(MODELS), unmount_change(BASE)]
    );
    assert_eq!(fake.mount_table(), others);
}

/// The mount at the base says which disk the slot has. An unmount that
/// meets a path in use keeps it, so a repeat that finds another disk at the
/// slot is refused by the base and does not answer "done" for a volume
/// whose path is still in the guest. Here the disk of slot 1 was never
/// mounted, so nothing but the base of slot 0 says that it is not the disk
/// of slot 0. With the bus as it was, the repeat takes off what is left.
#[test]
fn a_repeat_that_finds_another_disk_at_the_slot_after_a_busy_unmount_is_refused() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.fault(Fault::Busy(PathBuf::from(MODELS)));
    let error = volumes.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(error.failure(), VolumeFailure::UnmountBusy);
    fake.state().faults.clear();
    change_places(&fake);
    let before = fake.changes().len();

    let answer = volumes.unmount(&unmount_request(0));

    assert_eq!(
        answer.map_err(|error| (error.failure(), error.message())),
        Err((
            VolumeFailure::UnmountFailed,
            "the base of the slot shows another device"
        ))
    );
    assert_eq!(unmounts_since(&fake, before), NO_CHANGE);
    let left = [entry(BASE, "/"), entry(MODELS, "/models/v1")];
    assert_eq!(fake.mount_table(), left);

    change_places(&fake);
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(
        unmounts_since(&fake, before),
        [unmount_change(MODELS), unmount_change(BASE)]
    );
    assert_eq!(fake.mount_table(), NO_MOUNT);
}

/// An unmount that could not take a path off leaves the mount at the base of
/// its slot, so the table still says whose that path is. Here the unmount of
/// slot 1 finds its path in use. Then the disk of slot 0 leaves the bus, so
/// the bus gives slot 0 the disk of slot 1. An unmount of slot 0 is refused,
/// and the path of the other volume stays.
#[test]
fn an_unmount_for_a_slot_leaves_the_path_that_a_busy_unmount_of_another_slot_left() {
    let (volumes, fake) = guest();
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    assert_eq!(volumes.mount(&second), Ok(()));
    fake.fault(Fault::Busy(PathBuf::from("/mnt/two")));
    let busy = volumes.unmount(&unmount_request(1)).unwrap_err();
    assert_eq!(busy.failure(), VolumeFailure::UnmountBusy);
    fake.state().faults.clear();
    let mounts = fake.mount_table();
    fake.state().disks.retain(|disk| disk.name != "vdb");
    let before = fake.changes().len();

    let answer = volumes.unmount(&unmount_request(0));

    assert_eq!(
        answer.map_err(|error| (error.failure(), error.message())),
        Err((
            VolumeFailure::UnmountFailed,
            "the device of the slot is mounted for another slot"
        ))
    );
    assert_eq!(unmounts_since(&fake, before), NO_CHANGE);
    assert_eq!(fake.mount_table(), mounts, "each mount stays");
}

/// The first volume at one path below `/mnt/a` and the second volume at one
/// path below `/mnt/c`, and the mounts of the second volume.
fn two_volumes_below_two_directories() -> (Asked, Fake, [MountEntry; 2]) {
    let (volumes, fake) = guest();
    let first = mount_of(0, FIRST, vec![root_at("/mnt/a/data")]);
    assert_eq!(volumes.mount(&first), Ok(()));
    let second = mount_of(1, SECOND, vec![root_at("/mnt/c/data")]);
    assert_eq!(volumes.mount(&second), Ok(()));
    let others = [
        entry_of("/run/space-volumes/1", 32, "/", false),
        entry_of("/mnt/c/data", 32, "/", false),
    ];
    (volumes, fake, others)
}

/// The names of `/mnt/a` and `/mnt/c` change right after the next read of
/// the mount table.
fn names_change_after_the_next_read(fake: &Fake, one: &str, other: &str) {
    let after_read = fake.state().table_reads + 1;
    fake.fault(Fault::NamesChange {
        after_read,
        one: PathBuf::from(one),
        other: PathBuf::from(other),
    });
}

/// The mount table names a mount by its path, and a workload that owns the
/// directory above two mount paths can change the names in it. Here the
/// directories `/mnt/a` and `/mnt/c` change names right after the unmount
/// read the table, so the path of the first volume's mount leads into the
/// mount of the second volume. An unmount by that path would take off the
/// mount of another device. The guest makes no unmount call there: the
/// second volume keeps both mounts, the first volume keeps its mount where
/// the names took it and with it the mount at its base, and the answer is
/// not "done". A repeat reads the table anew and takes both off.
#[test]
fn an_unmount_leaves_the_mount_of_another_volume_that_took_the_path_of_its_own() {
    let (volumes, fake, _) = two_volumes_below_two_directories();
    names_change_after_the_next_read(&fake, "/mnt/a", "/mnt/c");
    let before = fake.changes().len();

    let error = volumes.unmount(&unmount_request(0)).unwrap_err();

    assert_eq!(error.failure(), VolumeFailure::UnmountFailed);
    let second_volume = [
        entry_of("/run/space-volumes/1", 32, "/", false),
        entry_of("/mnt/a/data", 32, "/", false),
    ];
    assert_eq!(
        fake.mount_table(),
        [
            entry(BASE, "/"),
            entry("/mnt/c/data", "/"),
            second_volume[0].clone(),
            second_volume[1].clone(),
        ]
    );
    assert_eq!(unmounts_since(&fake, before), NO_CHANGE);
    assert!(!error.message().contains("/mnt"));

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(
        unmounts_since(&fake, before),
        [unmount_change("/mnt/c/data"), unmount_change(BASE)]
    );
    assert_eq!(fake.mount_table(), second_volume);
}

/// The control of the test above. With the names as they were, and with
/// names that changed before the unmount read the table, each path of the
/// table leads into its own mount: the unmount takes off the mounts of its
/// volume, at the paths they have by then, and leaves the second volume.
#[test]
fn an_unmount_takes_off_its_own_mounts_when_the_names_above_them_do_not_change_after_the_read() {
    let (volumes, fake, others) = two_volumes_below_two_directories();
    let before = fake.changes().len();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(
        unmounts_since(&fake, before),
        [unmount_change("/mnt/a/data"), unmount_change(BASE)]
    );
    assert_eq!(fake.mount_table(), others);

    let (volumes, fake, others) = two_volumes_below_two_directories();
    fake.state()
        .change_names(Path::new("/mnt/a"), Path::new("/mnt/c"));
    let before = fake.changes().len();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(
        unmounts_since(&fake, before),
        [unmount_change("/mnt/c/data"), unmount_change(BASE)]
    );
    assert_eq!(
        fake.mount_table(),
        [others[0].clone(), entry_of("/mnt/a/data", 32, "/", false)]
    );
}

/// Each row keeps the guest from the place of a mount of the volume. A
/// mount whose place is not found is not unmounted by its path: it stays,
/// the mount at the base stays with it, and the answer is not "done".
#[test]
fn an_unmount_leaves_a_mount_whose_place_it_does_not_find() {
    type Row<'a> = (&'a str, fn(&Fake), &'a [&'a str], &'a [MountEntry]);
    let rows: [Row; 2] = [
        (
            "the directory above the path has another name and nothing took its name",
            |fake| names_change_after_the_next_read(fake, "/mnt/a", "/mnt/b"),
            &[],
            &[entry(BASE, "/"), entry("/mnt/b/data", "/")],
        ),
        (
            "the place of a mount cannot be read",
            |fake| fake.fault(Fault::MountPlace),
            &[],
            &[entry(BASE, "/"), entry("/mnt/a/data", "/")],
        ),
    ];

    for (name, arrange, calls, left) in rows {
        let (volumes, fake, others) = two_volumes_below_two_directories();
        arrange(&fake);
        let before = fake.changes().len();

        let error = volumes.unmount(&unmount_request(0)).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::UnmountFailed, "{name}");
        let calls: Vec<Change> = calls.iter().map(|path| unmount_change(path)).collect();
        assert_eq!(unmounts_since(&fake, before), calls, "{name}");
        let mut table = fake.mount_table();
        table.retain(|mount| !others.contains(mount));
        assert_eq!(table, left, "{name}");
        assert_eq!(fake.mount_table().len(), left.len() + 2, "{name}");
    }
}

/// A third call is as the second. No unmount is answered from a note, so
/// each call after the one that took the last mount off reads the mount
/// table, finds no mount of the device and changes nothing. It is so after an
/// unmount that went well and after one that first met a mount in use.
#[test]
fn a_third_unmount_changes_nothing_as_the_repeat_before_it() {
    let (volumes, fake, others) = two_volumes();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    for call in ["the repeat", "the third call"] {
        let before = fake.changes().len();
        assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()), "{call}");
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{call}");
        assert_eq!(fake.mount_table(), others, "{call}");
    }

    let (volumes, fake, others) = two_volumes();
    fake.fault(Fault::Busy(PathBuf::from(MODELS)));
    let error = volumes.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(error.failure(), VolumeFailure::UnmountBusy);
    fake.state().faults.clear();
    let before = fake.changes().len();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(
        unmounts_since(&fake, before),
        [unmount_change(MODELS), unmount_change(BASE)]
    );
    let before = fake.changes().len();
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(unmounts_since(&fake, before), NO_CHANGE);
    assert_eq!(fake.mount_table(), others);
}

/// What the bus of the guest does right after an answer of the host.
#[derive(Clone, Copy, Debug)]
enum Bus {
    Stays,
    /// The disks of slot 0 and slot 1 change places.
    ChangesPlaces,
    /// The disk of slot 0 leaves, so the disk of slot 1 is the first after
    /// the root.
    LosesTheFirstDisk,
}

/// The disks of slot 0 and slot 1 change places on the bus.
fn change_places(fake: &Fake) {
    let mut state = fake.state();
    let first = state.disks[1].bus_device.clone();
    state.disks[1].bus_device = state.disks[2].bus_device.clone();
    state.disks[2].bus_device = first;
}

/// A host that says what the fake says. The guest reads which disk a slot
/// has only after the answer, and by then the bus has changed.
struct HostBeforeTheBusChanges<'a> {
    fake: &'a Fake,
    bus: Bus,
}

impl SlotHost for HostBeforeTheBusChanges<'_> {
    fn slot(&self, slot: u32, left: Option<Duration>) -> Result<SlotAnswer, NoAnswer> {
        let answer = self.fake.slot(slot, left);
        match self.bus {
            Bus::Stays => {}
            Bus::ChangesPlaces => change_places(self.fake),
            Bus::LosesTheFirstDisk => self.fake.state().disks.retain(|disk| disk.name != "vdb"),
        }
        answer
    }
}

/// The host confirms slot 0, and then the bus gives slot 0 the disk of the
/// volume of slot 1. The mount table shows that disk at the base of slot 1,
/// so the unmount is refused: it makes no unmount call, and each mount of
/// each volume stays. With the bus as it was, the same call takes off the
/// volume of slot 0 alone.
#[test]
fn an_unmount_of_a_slot_whose_disk_moved_after_the_answer_leaves_the_other_volume() {
    for bus in [Bus::ChangesPlaces, Bus::LosesTheFirstDisk] {
        let (volumes, fake, _) = two_volumes();
        let before = fake.changes().len();
        let mounts = fake.mount_table();
        let host = HostBeforeTheBusChanges { fake: &fake, bus };

        let answer = volumes.volumes.unmount(&unmount_request(0), &host);

        assert_eq!(fake.mount_table(), mounts, "{bus:?}: each mount stays");
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{bus:?}");
        let error = answer.expect_err("the unmount is refused");
        assert_eq!(error.failure(), VolumeFailure::UnmountFailed, "{bus:?}");
        assert_eq!(
            error.message(),
            "the device of the slot is mounted for another slot",
            "{bus:?}"
        );
    }

    // The volume of slot 0 is not mounted, as for a repeat of its unmount.
    for bus in [Bus::ChangesPlaces, Bus::LosesTheFirstDisk] {
        let (volumes, fake) = guest();
        let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
        assert_eq!(volumes.mount(&second), Ok(()));
        let mounts = fake.mount_table();
        let host = HostBeforeTheBusChanges { fake: &fake, bus };

        let answer = volumes.volumes.unmount(&unmount_request(0), &host);

        assert_eq!(
            fake.mount_table(),
            mounts,
            "{bus:?}: each mount of the other volume stays"
        );
        assert_eq!(
            answer.map_err(|error| error.failure()),
            Err(VolumeFailure::UnmountFailed),
            "{bus:?}"
        );
    }

    let (volumes, fake, others) = two_volumes();
    let host = HostBeforeTheBusChanges {
        fake: &fake,
        bus: Bus::ChangesPlaces,
    };
    let error = volumes.volumes.unmount(&unmount_request(0), &host);
    assert_eq!(
        error.map_err(|error| error.failure()),
        Err(VolumeFailure::UnmountFailed)
    );
    change_places(&fake);
    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));
    assert_eq!(fake.mount_table(), others);
}

/// The control of the test before: the same host and the same call, and the
/// bus stays as it was.
#[test]
fn an_unmount_of_a_slot_whose_disk_stayed_after_the_answer_takes_off_its_own_volume() {
    let (volumes, fake, others) = two_volumes();
    let host = HostBeforeTheBusChanges {
        fake: &fake,
        bus: Bus::Stays,
    };

    assert_eq!(volumes.volumes.unmount(&unmount_request(0), &host), Ok(()));

    assert_eq!(fake.mount_table(), others);
}

/// A guest whose bus gives slot 0 the disk of the volume of slot 1. That
/// volume is mounted at the path, or only its mount at the base of slot 1 is
/// left. The disk can carry the file system that a request for slot 0 names.
fn guest_with_the_disk_of_slot_one_at_slot_zero(
    path: Option<&str>,
    same_filesystem: bool,
) -> (Asked, Fake) {
    let (volumes, fake) = guest();
    match path {
        Some(path) => {
            let second = mount_of(1, SECOND, vec![root_at(path)]);
            assert_eq!(volumes.mount(&second), Ok(()));
        }
        None => fake.mounted("/run/space-volumes/1", "vdc", "/", false),
    }
    change_places(&fake);
    if same_filesystem {
        let first = FIRST.parse().unwrap();
        fake.state().filesystems.insert("vdc".to_owned(), first);
    }
    (volumes, fake)
}

/// The bus gives slot 0 the disk of the volume of slot 1, and that disk
/// carries another file system than the request names. The mount is refused
/// for the file system before it makes a directory, a mount or a bind. Its
/// answer gives neither fact: the mounts of the device are those of the
/// volume of slot 1.
#[test]
fn a_mount_of_a_slot_whose_disk_is_at_the_base_of_another_slot_is_refused_and_changes_nothing() {
    let rows = [
        ("the other volume is mounted at a path", Some("/mnt/two")),
        ("only the mount at the base of the other slot is left", None),
    ];

    for (name, path) in rows {
        let (volumes, fake) = guest_with_the_disk_of_slot_one_at_slot_zero(path, false);
        let before = fake.changes().len();
        let mounts = fake.mount_table();
        let folders = fake.folders();

        let error = volumes.mount(&write_first()).unwrap_err();

        assert_eq!(error.failure(), VolumeFailure::FilesystemMismatch, "{name}");
        assert_eq!(error.aftermath(), NOT_KNOWN, "{name}");
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
    }
}

/// A call acts only on the disk of its own slot. The bus gives slot 0 the
/// disk of the volume of slot 1, the mount table shows that disk at the base
/// of slot 1, and the disk carries the file system that the request names.
/// The mount is refused and changes nothing, also when each path of the
/// request shows that disk already. The answer gives neither fact.
#[test]
fn a_mount_for_a_slot_is_refused_when_its_disk_is_at_the_base_of_another_slot() {
    let rows = [
        ("each path of the request shows the disk", Some(PATH)),
        (
            "the other volume is mounted at another path",
            Some("/mnt/two"),
        ),
        ("only the mount at the base of the other slot is left", None),
    ];

    for (name, path) in rows {
        let (volumes, fake) = guest_with_the_disk_of_slot_one_at_slot_zero(path, true);
        let before = fake.changes().len();
        let mounts = fake.mount_table();
        let folders = fake.folders();

        let answer = volumes.mount(&write_first());

        assert_eq!(
            answer
                .as_ref()
                .map_err(|error| (error.failure(), error.message())),
            Err((
                VolumeFailure::MountFailed,
                "the device of the slot is mounted for another slot"
            )),
            "{name}: the mount is refused"
        );
        assert_eq!(
            answer.map_err(|error| error.aftermath()),
            Err(NOT_KNOWN),
            "{name}"
        );
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
    }
}

/// A call acts only on the disk of its own slot. The volume of slot 0 is
/// mounted, and the base of slot 0 holds no mount of the disk that the bus
/// gives for slot 0. The unmount is refused: it makes no unmount call, and
/// each mount stays. With the bus as it was, the same call takes off the
/// volume of slot 0 alone.
#[test]
fn an_unmount_for_a_slot_is_refused_when_its_base_shows_another_device() {
    let rows = [
        ("one bind of the other disk is left", Some("/mnt/two")),
        ("the other disk was never mounted", None),
    ];

    for (name, bind_of_the_other_disk) in rows {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&three_places()), Ok(()), "{name}");
        if let Some(path) = bind_of_the_other_disk {
            fake.mounted(path, "vdc", "/", false);
        }
        change_places(&fake);
        let before = fake.changes().len();
        let mounts = fake.mount_table();

        let answer = volumes.unmount(&unmount_request(0));

        assert_eq!(fake.mount_table(), mounts, "{name}: each mount stays");
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{name}");
        assert_eq!(
            answer.map_err(|error| (error.failure(), error.message())),
            Err((
                VolumeFailure::UnmountFailed,
                "the base of the slot shows another device"
            )),
            "{name}: the unmount is refused"
        );

        change_places(&fake);
        assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()), "{name}");
        let first = entry_of(BASE, 16, "/", false).device;
        let left: Vec<_> = mounts
            .into_iter()
            .filter(|mount| mount.device != first)
            .collect();
        assert_eq!(fake.mount_table(), left, "{name}");
    }
}

/// Outside those cases an unmount acts on what the table shows. The disk of
/// slot 0 is at the base of slot 0, so it is the disk of the slot, and a
/// mount of another device lies over the base. Each path of the volume goes
/// off; the mount at the base stays under the other mount, which is not
/// touched; the answer is "busy".
#[test]
fn an_unmount_of_a_slot_whose_base_is_under_a_mount_of_another_device_takes_off_each_path() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.mounted(BASE, "a device that is no disk", "/", false);
    let over_the_base = fake.mount_table().pop().unwrap();
    let before = fake.changes().len();

    let answer = volumes.unmount(&unmount_request(0));

    assert_eq!(
        answer.map_err(|error| (error.failure(), error.message())),
        Err((
            VolumeFailure::UnmountBusy,
            "a mount of the volume is in use or under another mount"
        ))
    );
    assert_eq!(
        unmounts_since(&fake, before),
        [
            unmount_change(CACHE),
            unmount_change(MODELS),
            unmount_change(PATH),
        ]
    );
    assert_eq!(fake.mount_table(), [entry(BASE, "/"), over_the_base]);
}

/// The refusal of a call whose device is not at the base of its slot, in a
/// guest where a disk of a slot is mounted and at no base.
const WITHOUT_A_BASE: &str = "a disk of a slot is mounted with no mount at a base";

/// Takes each mount at the base of a slot off the table and leaves each
/// path, as one with the right to unmount in the guest can. The guest itself
/// takes a base off only after each path of its volume.
fn take_off_each_base(fake: &Fake) {
    fake.state()
        .mounts
        .retain(|mount| !mount.path.starts_with(BASES_FOLDER));
}

/// The mount at the base says which disk a slot has. With no base left, the
/// table does not say which mounts are of the volume of the slot, so an
/// unmount whose device is not at the base of its slot takes nothing off and
/// does not answer "done". Here both volumes are mounted, or the first alone,
/// and the bus gives slot 0 another disk after the answer of the host, or the
/// same. The unmount of the first row would else take off the path of the
/// other volume, and that of the second row would answer "done" with each
/// path of its volume left.
#[test]
fn an_unmount_with_no_base_left_is_refused_and_takes_no_mount_off() {
    let rows = [
        (
            "the bus gives the disk of the other volume",
            true,
            Bus::ChangesPlaces,
        ),
        (
            "the bus gives a disk that was never mounted",
            false,
            Bus::ChangesPlaces,
        ),
        ("the bus gives the disk of the volume", true, Bus::Stays),
    ];

    for (name, other_volume, bus) in rows {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&three_places()), Ok(()), "{name}");
        if other_volume {
            let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
            assert_eq!(volumes.mount(&second), Ok(()), "{name}");
        }
        take_off_each_base(&fake);
        let before = fake.changes().len();
        let mounts = fake.mount_table();
        let host = HostBeforeTheBusChanges { fake: &fake, bus };

        let answer = volumes.volumes.unmount(&unmount_request(0), &host);

        assert_eq!(
            answer.map_err(|error| (error.failure(), error.message())),
            Err((VolumeFailure::UnmountFailed, WITHOUT_A_BASE)),
            "{name}: the unmount is refused"
        );
        assert_eq!(unmounts_since(&fake, before), NO_CHANGE, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}: each mount stays");
        assert_eq!(mounts.len(), if other_volume { 4 } else { 3 }, "{name}");
    }
}

/// The control of the test before. A slot whose disk is at its base is
/// unmounted also while the disk of another slot is at a path and at no
/// base: the base says which mounts are its own, and the other mount stays.
#[test]
fn an_unmount_of_a_slot_whose_disk_is_at_its_base_is_taken_beside_a_disk_with_no_base() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&three_places()), Ok(()));
    fake.mounted("/mnt/two", "vdc", "/", false);
    let before = fake.changes().len();

    assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()));

    assert_eq!(
        unmounts_since(&fake, before),
        [CACHE, MODELS, PATH, BASE].map(unmount_change)
    );
    assert_eq!(fake.mount_table(), [entry_of("/mnt/two", 32, "/", false)]);
}

/// A disk left the bus, a mount of it stayed, and the bus gives slot 0 the
/// next disk. The base of the slot does not show that disk alone, so nothing
/// says that the volume of the call is not the one still mounted. The unmount
/// is not done, takes off no mount of the disk that left and notes nothing:
/// the same claim mounts once that mount is gone.
#[test]
fn an_unmount_is_not_done_while_a_mount_of_a_disk_off_the_bus_stays() {
    let rows = [
        (
            "the mount is at a path alone",
            &[(PATH, "vdb")][..],
            (VolumeFailure::UnmountUnknown, OFF_THE_BUS),
        ),
        // The call takes the next disk's mount off the base, so the repeat
        // finds the disk that left there.
        (
            "the next disk covers it at the base of the slot",
            &[(BASE, "vdb"), (BASE, "vdc")][..],
            (
                VolumeFailure::UnmountFailed,
                "the base of the slot shows another device",
            ),
        ),
    ];

    for (name, mounts, of_the_repeat) in rows {
        let (volumes, fake) = guest();
        for (path, disk) in mounts {
            fake.mounted(path, disk, "/", false);
        }
        let left = [fake.mount_table().remove(0)];
        fake.state().disks.retain(|disk| disk.name != "vdb");

        let of_the_call = (VolumeFailure::UnmountUnknown, OFF_THE_BUS);
        for (call, told) in [("the call", of_the_call), ("its repeat", of_the_repeat)] {
            assert_eq!(
                volumes
                    .unmount(&unmount_request(0))
                    .map_err(|error| (error.failure(), error.message())),
                Err(told),
                "{name}: {call}"
            );
            assert_eq!(fake.mount_table(), left, "{name}: {call}");
        }

        fake.state().mounts.clear();
        let next = mount_of(0, SECOND, vec![root_at(PATH)]);
        assert_eq!(volumes.mount(&next), Ok(()), "{name}");
    }
}

/// The controls of the test before. A slot whose base shows its disk is
/// unmounted while another disk left a mount, and so is the repeat of that
/// call, which finds no base: the guest noted that it was done.
#[test]
fn an_unmount_that_is_done_stays_done_beside_a_mount_of_a_disk_off_the_bus() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    fake.mounted("/mnt/two", "vdc", "/", false);
    fake.state().disks.retain(|disk| disk.name != "vdc");

    for call in ["the call", "its repeat"] {
        assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()), "{call}");
        assert_eq!(
            fake.mount_table(),
            [entry_of("/mnt/two", 32, "/", false)],
            "{call}"
        );
    }
}

/// A call that saw the slot's disk at the base can take all off and then
/// fail. Its repeat finds no base, and ends "all off" also while the mount of
/// a disk off the bus stays.
#[test]
fn an_unmount_that_failed_after_it_saw_its_base_is_done_by_its_repeat() {
    // The first call reads the table twice: before and after its unmounts.
    let last_read = |fake: &Fake| Fault::MountsRead(fake.state().table_reads + 2);
    let rows = [
        ("the device is held", Some(Fault::DeviceHeld)),
        ("the device cannot be opened", Some(Fault::DeviceOpen)),
        ("the last read of the table fails", None),
    ];

    for (name, fault) in rows {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&write_first()), Ok(()), "{name}");
        fake.mounted("/mnt/two", "vdc", "/", false);
        fake.state().disks.retain(|disk| disk.name != "vdc");
        let fault = fault.unwrap_or_else(|| last_read(&fake));
        fake.fault(fault);

        assert!(volumes.unmount(&unmount_request(0)).is_err(), "{name}");
        fake.state().faults.clear();

        assert_eq!(volumes.unmount(&unmount_request(0)), Ok(()), "{name}");
        assert_eq!(
            fake.mount_table(),
            [entry_of("/mnt/two", 32, "/", false)],
            "{name}"
        );
    }
}

/// What a failed call saw at the base does not outlive a later mount. Here
/// the same claim is mounted again while the bus gives the slot another disk,
/// whose base is then taken off and which leaves the bus, and the first disk
/// is the slot's again.
#[test]
fn a_mount_drops_what_a_failed_unmount_saw_at_the_base() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    fake.fault(Fault::DeviceHeld);
    assert!(volumes.unmount(&unmount_request(0)).is_err());
    fake.state().faults.clear();

    fake.state().disks.retain(|disk| disk.name != "vdb");
    let again = mount_of(0, SECOND, vec![root_at(PATH)]);
    assert_eq!(volumes.mount(&again), Ok(()));
    take_off_each_base(&fake);
    let left = fake.mount_table();
    fake.state().disks.retain(|disk| disk.name != "vdc");
    fake.state().disks.push(disk("vdb", 16, "virtio-mmio.1"));

    assert_eq!(
        volumes
            .unmount(&unmount_request(0))
            .map_err(|error| (error.failure(), error.message())),
        Err((VolumeFailure::UnmountUnknown, OFF_THE_BUS))
    );
    assert_eq!(fake.mount_table(), left);
}

/// A mount that fails before it acts on the mounts leaves what a failed
/// unmount saw at the base, so the repeat of that unmount is still done beside
/// a lost mount. A mount call that answers an error has acted.
#[test]
fn only_an_act_on_the_mounts_drops_what_a_failed_unmount_saw() {
    let at_new_path = mount_of(0, FIRST, vec![root_at("/mnt/new")]);
    let not_done = Err((VolumeFailure::UnmountUnknown, OFF_THE_BUS));
    for (fault, request, of_the_repeat) in [
        (Fault::MakeFolder, at_new_path, Ok(())),
        (Fault::PrivateFolder, write_first(), Ok(())),
        (Fault::Mount, write_first(), not_done),
    ] {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&write_first()), Ok(()));
        fake.fault(Fault::DeviceHeld);
        assert!(volumes.unmount(&unmount_request(0)).is_err());
        fake.state().faults.clear();

        fake.fault(fault);
        assert!(volumes.mount(&request).is_err());
        fake.state().faults.clear();
        let left = lose_the_disk_of_slot_1(&volumes, &fake);

        assert_eq!(told(&volumes, &unmount_request(0)), of_the_repeat);
        assert_eq!(fake.mount_table(), left);
    }
}

/// The base is mounted already, so the binds are the first act of the mount.
/// The undo of the failed one takes the base off.
#[test]
fn a_failed_bind_on_a_mounted_base_drops_what_a_failed_unmount_saw() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    fake.fault(Fault::Busy(PathBuf::from(BASE)));
    assert!(volumes.unmount(&unmount_request(0)).is_err());
    fake.state().faults.clear();

    fake.fault(Fault::Bind(PathBuf::from(PATH)));
    assert!(volumes.mount(&write_first()).is_err());
    fake.state().faults.clear();
    let left = lose_the_disk_of_slot_1(&volumes, &fake);

    assert_eq!(
        told(&volumes, &unmount_request(0)),
        Err((VolumeFailure::UnmountUnknown, OFF_THE_BUS))
    );
    assert_eq!(fake.mount_table(), left);
}

/// What a failed call saw at the base counts only for the same disk. Here
/// the slot's disk leaves the bus after that call with a mount of it left.
#[test]
fn a_repeat_of_a_failed_unmount_is_not_done_for_another_disk_at_the_slot() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    fake.fault(Fault::DeviceHeld);
    assert!(volumes.unmount(&unmount_request(0)).is_err());
    fake.state().faults.clear();

    fake.mounted(PATH, "vdb", "/", false);
    let left = fake.mount_table();
    fake.state().disks.retain(|disk| disk.name != "vdb");

    assert_eq!(
        volumes
            .unmount(&unmount_request(0))
            .map_err(|error| (error.failure(), error.message())),
        Err((VolumeFailure::UnmountUnknown, OFF_THE_BUS))
    );
    assert_eq!(fake.mount_table(), left);
}

/// A mount acts on the disk that the bus gives for the slot now. Here the
/// volume of slot 0 is mounted at a path, and then the bus gives slot 0 the
/// disk of slot 1, which carries the file system that the request names. A
/// mount at a new path would mount that other disk for slot 0.
///
/// With the base of slot 0 left, the base shows that the slot has another
/// disk. With no base left, the table shows a disk of a slot at a path and at
/// no base, so nothing says which disk the slot has. Both mounts are refused
/// and change nothing.
///
/// In each row the volume of the call is still at its path, and the disk
/// that the bus gives has no mount. That is no fact of the volume, so the
/// answer gives neither fact. It is the same for a mount that is refused
/// before those tests: for the file system of the disk, or for its path.
#[test]
fn a_mount_for_a_slot_is_refused_when_the_bases_do_not_say_that_its_disk_is_free() {
    let at_a_new_path = || mount_of(0, FIRST, vec![root_at("/mnt/new")]);
    let rows = [
        (
            "the base of the slot is left",
            false,
            FIRST,
            at_a_new_path(),
            VolumeFailure::MountFailed,
            "another mount is at the base of the slot",
        ),
        (
            "no base is left",
            true,
            FIRST,
            at_a_new_path(),
            VolumeFailure::MountFailed,
            WITHOUT_A_BASE,
        ),
        (
            "the base of the slot is left, and the disk carries another file system",
            false,
            SECOND,
            at_a_new_path(),
            VolumeFailure::FilesystemMismatch,
            "the slot's device does not carry the expected file system",
        ),
        (
            "no base is left, and the call names the path of the volume again",
            true,
            FIRST,
            write_first(),
            VolumeFailure::PathIsMountPoint,
            "another mount is at the mount path",
        ),
    ];

    for (name, no_base, carried, request, failure, message) in rows {
        let (volumes, fake) = guest();
        assert_eq!(volumes.mount(&write_first()), Ok(()), "{name}");
        if no_base {
            take_off_each_base(&fake);
        }
        change_places(&fake);
        let carried = carried.parse().unwrap();
        fake.state().filesystems.insert("vdc".to_owned(), carried);
        let (changes, mounts, folders) = (fake.changes(), fake.mount_table(), fake.folders());
        assert!(
            mounts.contains(&entry(PATH, "/")),
            "{name}: the volume of the call is at its path"
        );

        let answer = volumes.mount(&request);

        assert_eq!(
            answer
                .as_ref()
                .map_err(|error| (error.failure(), error.message())),
            Err((failure, message)),
            "{name}: the mount is refused"
        );
        assert_eq!(
            answer.map_err(|error| error.aftermath()),
            Err(NOT_KNOWN),
            "{name}: the volume is mounted from another disk"
        );
        assert_eq!(fake.changes(), changes, "{name}");
        assert_eq!(fake.mount_table(), mounts, "{name}");
        assert_eq!(fake.folders(), folders, "{name}");
    }
}

/// The control of the test before. A device that is at the base of its slot
/// is the disk of the slot, so a mount that stopped after the mount at the
/// base is finished by its repeat, also while the disk of another slot is at
/// a path and at no base.
#[test]
fn a_mount_whose_device_is_at_its_base_is_finished_beside_a_disk_with_no_base() {
    let (volumes, fake) = guest();
    fake.mounted(BASE, "vdb", "/", false);
    fake.mounted("/mnt/two", "vdc", "/", false);

    assert_eq!(volumes.mount(&write_first()), Ok(()));

    assert_eq!(
        fake.mount_table(),
        [
            entry(BASE, "/"),
            entry_of("/mnt/two", 32, "/", false),
            entry(PATH, "/"),
        ]
    );
}

fn root() -> DeviceNumber {
    DeviceNumber {
        major: 254,
        minor: 0,
    }
}

fn names(disks: &[VirtioDisk], slots: u32) -> Vec<Option<&str>> {
    (0..slots)
        .map(|slot| slot_disk(disks, root(), slot).map(|disk| disk.name.as_str()))
        .collect()
}

/// The names say the opposite of the bus, and the bus wins.
#[test]
fn a_slot_is_a_place_on_the_bus_after_the_root_and_not_a_disk_name() {
    for (root_bus, first_bus, second_bus) in [
        ("virtio-mmio.0", "virtio-mmio.1", "virtio-mmio.10"),
        (
            "d0000000.virtio_mmio",
            "d0001000.virtio_mmio",
            "d000a000.virtio_mmio",
        ),
        ("LNRO0005:00", "LNRO0005:01", "LNRO0005:0a"),
        ("0000:00:03.0", "0000:00:04.0", "0000:00:10.0"),
    ] {
        let disks = [
            disk("vdb", 16, second_bus),
            disk("vdc", 32, first_bus),
            disk("vda", 0, root_bus),
        ];
        assert_eq!(
            names(&disks, 3),
            [Some("vdc"), Some("vdb"), None],
            "{root_bus}"
        );
    }
}

#[test]
fn a_disk_before_the_root_on_the_bus_is_no_slot() {
    let disks = [
        disk("vda", 0, "virtio-mmio.1"),
        disk("vdb", 16, "virtio-mmio.0"),
        disk("vdc", 32, "virtio-mmio.2"),
    ];
    assert_eq!(names(&disks, 2), [Some("vdc"), None]);
}

/// Each row changes the bus device of the slot's disk, or the root, to one
/// that gives no order.
#[test]
fn a_bus_that_gives_no_order_gives_no_disk() {
    for second_bus in [
        "virtio-mmio.1",
        "virtio-mmio.+2",
        "virtio-mmio.",
        "virtio-mmio.x",
        "0000:00:04.0",
        "0000:00:04",
        "g0000000.virtio_mmio",
        "LNRO0005:zz",
        "usb1",
        "",
    ] {
        let disks = [
            disk("vda", 0, "virtio-mmio.0"),
            disk("vdb", 16, "virtio-mmio.1"),
            disk("vdc", 32, second_bus),
        ];
        assert_eq!(names(&disks, 2), [None, None], "{second_bus:?}");
    }

    let disks = [
        disk("vdb", 16, "virtio-mmio.1"),
        disk("vdc", 32, "virtio-mmio.2"),
    ];
    assert_eq!(names(&disks, 1), [None], "no root among the disks");
}

fn pci_names(first_bus: &str, second_bus: &str) -> Vec<Option<&'static str>> {
    let disks = [
        disk("vdb", 16, second_bus),
        disk("vdc", 32, first_bus),
        disk("vda", 0, "0000:00:00.0"),
    ];
    (0..2)
        .map(|slot| {
            slot_disk(&disks, root(), slot).map(|disk| match disk.name.as_str() {
                "vdb" => "second",
                _ => "first",
            })
        })
        .collect()
}

/// Each row is two PCI addresses, the lower first. Only one part differs by
/// one step, and the part to its right is at its highest in the lower
/// address, so each part must count for more than all parts to its right.
#[test]
fn pci_disks_are_ordered_by_domain_then_bus_then_device_then_function() {
    for (lower, higher) in [
        ("0000:00:01.0", "0000:00:01.1"),
        ("0000:00:01.7", "0000:00:02.0"),
        ("0000:00:1f.7", "0000:01:00.0"),
        ("0000:ff:1f.7", "0001:00:00.0"),
        ("0000:00:00.1", "ffff:ff:1f.7"),
    ] {
        assert_eq!(
            pci_names(lower, higher),
            [Some("first"), Some("second")],
            "{lower} {higher}"
        );
        assert_eq!(
            pci_names(higher, lower),
            [Some("second"), Some("first")],
            "{higher} {lower}"
        );
    }
}

/// Each part of a PCI address is taken at its highest value and refused one
/// above it.
#[test]
fn a_pci_address_past_the_highest_value_of_a_part_gives_no_disk() {
    for (highest, above) in [
        ("ffff:00:01.0", "10000:00:01.0"),
        ("0000:ff:01.0", "0000:100:01.0"),
        ("0000:00:1f.0", "0000:00:20.0"),
        ("0000:00:01.7", "0000:00:01.8"),
    ] {
        assert_eq!(
            pci_names("0000:00:00.1", highest),
            [Some("first"), Some("second")],
            "{highest}"
        );
        assert_eq!(pci_names("0000:00:00.1", above), [None, None], "{above}");
    }
}

const REFUSED_BESIDE_A_LEFT_MOUNT: Result<(), (VolumeFailure, &str)> =
    Err((VolumeFailure::UnmountUnknown, OFF_THE_BUS));

/// The volume of slot 1 is mounted, then its disk leaves the bus. Gives the
/// two rows that stay.
fn lose_the_disk_of_slot_1(volumes: &Asked, fake: &Fake) -> Vec<MountEntry> {
    let before = fake.mount_table().len();
    let second = mount_of(1, SECOND, vec![root_at("/mnt/two")]);
    assert_eq!(volumes.mount(&second), Ok(()));
    fake.state().disks.retain(|disk| disk.name != "vdc");
    let left = fake.mount_table().split_off(before);
    assert_eq!(left.len(), 2);
    left
}

/// What the caller of an unmount is told.
fn told(volumes: &Asked, request: &VolumeUnmount) -> Result<(), (VolumeFailure, &'static str)> {
    volumes
        .unmount(request)
        .map_err(|error| (error.failure(), error.message()))
}

/// The note of a done unmount is of its claim. A newer claim of the slot, with
/// nothing mounted for it, is not done while a lost mount stays.
#[test]
fn a_new_claim_after_a_done_unmount_is_not_done_with_no_base() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    let left = lose_the_disk_of_slot_1(&volumes, &fake);
    assert_eq!(told(&volumes, &unmount_request(0)), Ok(()));

    fake.state()
        .host_says
        .insert(0, Ok(Some(holds(VOLUME_ID, 2))));
    let newer = validate_unmount_volume(UnmountVolumeRequest {
        slot: 0,
        volume_id: VOLUME_ID.to_owned(),
        vm_run_id: VM_RUN_ID.to_owned(),
        attachment_id: attachment(2),
        time_left: None,
    })
    .unwrap();
    assert_eq!(told(&volumes, &newer), REFUSED_BESIDE_A_LEFT_MOUNT);
    assert_eq!(fake.mount_table(), left);
}

/// A guest that goes on from a snapshot of its memory keeps its notes, and the
/// host names another run of the VM. An attachment id is of one attachment, so
/// the notes hold in the new run: an attachment that ended stays ended, and
/// the repeat of an unmount that was done, or that saw its base and then
/// failed, is done also beside a mount that a disk off the bus left. A new
/// attachment is taken.
#[test]
fn what_a_guest_noted_of_an_attachment_holds_in_a_new_run_of_its_vm() {
    const NEW_RUN: &str = "88888888-0000-4000-8000-000000000002";
    let mount = |number: u64| {
        validate_mount_volume(MountVolumeRequest {
            slot: 0,
            filesystem_uuid: FIRST.to_owned(),
            volume_id: VOLUME_ID.to_owned(),
            vm_run_id: NEW_RUN.to_owned(),
            attachment_id: attachment(number),
            entries: vec![root_at(PATH)],
            time_left: None,
        })
        .unwrap()
    };
    let unmount = validate_unmount_volume(UnmountVolumeRequest {
        slot: 0,
        volume_id: VOLUME_ID.to_owned(),
        vm_run_id: NEW_RUN.to_owned(),
        attachment_id: attachment(1),
        time_left: None,
    })
    .unwrap();
    let resumed = |fake: &Fake| {
        fake.state().faults.clear();
        fake.state().host_runs = Some(NEW_RUN.to_owned());
        fake.changes()
    };
    let refusal = |mounted: Result<(), MountError>| mounted.map_err(|error| error.failure());

    let (undone, fake) = guest();
    fake.fault(Fault::Bind(PathBuf::from(PATH)));
    undone.mount(&write_first()).unwrap_err();
    let changes = resumed(&fake);
    let mount_of_undone = refusal(undone.mount(&mount(1)));
    assert_eq!(fake.changes(), changes);

    let (done, fake) = guest();
    assert_eq!(done.mount(&write_first()), Ok(()));
    let left = lose_the_disk_of_slot_1(&done, &fake);
    assert_eq!(told(&done, &unmount_request(0)), Ok(()));
    let changes = resumed(&fake);
    let repeat_of_done = told(&done, &unmount);
    let mount_of_done = refusal(done.mount(&mount(1)));

    let (failed, busy) = guest();
    assert_eq!(failed.mount(&write_first()), Ok(()));
    lose_the_disk_of_slot_1(&failed, &busy);
    busy.fault(Fault::DeviceHeld);
    let held = failed.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(held.failure(), VolumeFailure::UnmountBusy);
    resumed(&busy);
    let repeat_of_failed = told(&failed, &unmount);

    assert_eq!(
        (
            ("a mount after an undone one", mount_of_undone),
            ("the repeat of a done unmount", repeat_of_done),
            ("a mount after a done unmount", mount_of_done),
            ("the repeat of a failed unmount", repeat_of_failed),
        ),
        (
            (
                "a mount after an undone one",
                Err(VolumeFailure::AttachmentEnded)
            ),
            ("the repeat of a done unmount", Ok(())),
            (
                "a mount after a done unmount",
                Err(VolumeFailure::SlotLeaving)
            ),
            ("the repeat of a failed unmount", Ok(())),
        )
    );
    assert_eq!(fake.changes(), changes);
    assert_eq!(fake.mount_table(), left);

    undone
        .host
        .state()
        .host_says
        .insert(0, Ok(Some(holds(VOLUME_ID, 2))));
    assert_eq!(undone.mount(&mount(2)), Ok(()), "a new attachment");
}

/// Only the guest agent starts again, so it keeps no note of the unmount it
/// did. A lost mount does not say whose volume it shows, so the repeat is
/// told that this is not known.
#[test]
fn a_repeat_after_the_agent_restarted_is_not_known_beside_a_lost_mount() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    let left = lose_the_disk_of_slot_1(&volumes, &fake);
    assert_eq!(told(&volumes, &unmount_request(0)), Ok(()));

    let restarted = Asked::new(fake.clone());
    let (failure, message) = told(&restarted, &unmount_request(0)).unwrap_err();
    assert_eq!(
        (failure.as_str(), message),
        ("volume-unmount-unknown", OFF_THE_BUS)
    );
    assert_eq!(fake.mount_table(), left);
}

/// The read of the table that looks for a lost mount fails once. It is the
/// third read of a call that had nothing to take off.
#[test]
fn an_unmount_whose_look_for_a_lost_mount_fails_notes_nothing() {
    for (lost, of_the_repeat) in [(false, Ok(())), (true, REFUSED_BESIDE_A_LEFT_MOUNT)] {
        let (volumes, fake) = guest();
        if lost {
            lose_the_disk_of_slot_1(&volumes, &fake);
        }
        let table = fake.mount_table();
        let before = fake.state().table_reads;
        fake.fault(Fault::MountsRead(before + 3));

        assert_eq!(
            told(&volumes, &unmount_request(0)),
            Err((
                VolumeFailure::UnmountFailed,
                "the mount table could not be read"
            )),
            "lost: {lost}"
        );
        assert_eq!(fake.state().table_reads, before + 3, "lost: {lost}");
        assert!(volumes.volumes.unmounted().is_empty(), "lost: {lost}");

        assert_eq!(
            told(&volumes, &unmount_request(0)),
            of_the_repeat,
            "lost: {lost}"
        );
        assert_eq!(fake.mount_table(), table, "lost: {lost}");
    }
}

/// An unmount saw its base and then failed, so the guest keeps its claim and
/// the device. An unmount of another claim at the slot, with the same device,
/// is not judged by that. The repeat of the first one still is.
#[test]
fn what_a_failed_unmount_saw_at_the_base_does_not_count_for_another_claim() {
    let (volumes, fake) = guest();
    assert_eq!(volumes.mount(&write_first()), Ok(()));
    let left = lose_the_disk_of_slot_1(&volumes, &fake);
    fake.fault(Fault::DeviceHeld);
    let first = volumes.unmount(&unmount_request(0)).unwrap_err();
    assert_eq!(first.failure(), VolumeFailure::UnmountBusy);
    fake.state().faults.clear();

    fake.state()
        .host_says
        .insert(0, Ok(Some(holds("volume-b", 1))));
    let of_b = validate_unmount_volume(UnmountVolumeRequest {
        slot: 0,
        volume_id: "volume-b".to_owned(),
        vm_run_id: VM_RUN_ID.to_owned(),
        attachment_id: attachment(1),
        time_left: None,
    })
    .unwrap();
    assert_eq!(told(&volumes, &of_b), REFUSED_BESIDE_A_LEFT_MOUNT);
    assert!(volumes.volumes.unmounted().is_empty());

    fake.state()
        .host_says
        .insert(0, Ok(Some(holds(VOLUME_ID, 1))));
    assert_eq!(told(&volumes, &unmount_request(0)), Ok(()));
    assert_eq!(fake.mount_table(), left);
}

/// An unmount that is done never saw the slot's disk at the base. A disk
/// leaves the bus later with its mount. The repeat of the call is still done.
#[test]
fn an_unmount_that_is_done_stays_done_when_a_disk_leaves_the_bus_later() {
    let (volumes, fake) = guest();
    assert_eq!(told(&volumes, &unmount_request(0)), Ok(()));
    let left = lose_the_disk_of_slot_1(&volumes, &fake);

    assert_eq!(told(&volumes, &unmount_request(0)), Ok(()));
    assert_eq!(fake.mount_table(), left);
}

/// The disk of slot 1 is gone and the disk of slot 0, next to it on the bus,
/// is not. The mount that the gone disk left is still seen as such.
#[test]
fn a_left_mount_is_seen_while_the_disk_of_the_slot_below_is_on_the_bus() {
    let (volumes, fake) = guest();
    fake.mounted("/mnt/two", "vdc", "/", false);
    fake.state().disks.retain(|disk| disk.name != "vdc");

    assert_eq!(
        told(&volumes, &unmount_request(0)),
        REFUSED_BESIDE_A_LEFT_MOUNT
    );
    assert_eq!(fake.mount_table(), [entry_of("/mnt/two", 32, "/", false)]);
}

/// The time of a call is the caller's, neither more nor less. A mount holds its
/// slot and the guest; a mount of that slot, an unmount of it and a check each
/// come with half a second. Each answers "out of time" not before that and not
/// after three times that.
#[test]
fn a_call_out_of_time_ends_at_its_time_and_not_at_a_multiple_of_it() {
    let (volumes, fake) = guest();
    let volumes = &volumes;
    fake.hold_mount_calls();
    let time = Duration::from_millis(500);
    let late_mount = mount_within(time, 0, FIRST, "/mnt/late");
    let late_unmount = unmount_within(time, 0);
    let late_check = check_within(time, "/mnt/late");

    std::thread::scope(|scope| {
        let first = scope.spawn(|| volumes.mount(&three_places()));
        let first_held = fake.a_mount_call_is_held();
        // The three late calls run on their own thread, so a call that
        // waits with no limit is seen here and let go, and does not hang the
        // test.
        let late = scope.spawn(|| {
            let timed = |call: &dyn Fn() -> Result<(), VolumeFailure>| {
                let from = Instant::now();
                let answer = call();
                (answer, from.elapsed())
            };
            [
                (
                    "mount",
                    timed(&|| volumes.mount(&late_mount).map_err(|error| error.failure())),
                ),
                (
                    "unmount",
                    timed(&|| {
                        volumes
                            .unmount(&late_unmount)
                            .map_err(|error| error.failure())
                    }),
                ),
                (
                    "check",
                    timed(&|| volumes.check(&late_check).map_err(|error| error.failure())),
                ),
            ]
        });
        let all_ended = came_true(time * 12, || late.is_finished());
        fake.let_mount_calls_go();
        let answers = late.join().expect("the late calls ended");

        assert!(
            all_ended,
            "a late call had not answered at twelve times its time, with the first mount still held"
        );
        assert!(first_held, "the first mount did not reach its mount call");
        for (call, (answer, took)) in answers {
            assert_eq!(answer, Err(VolumeFailure::DeadlineExceeded), "{call}");
            assert!(
                took >= time,
                "{call} gave up after {took:?}, before {time:?}"
            );
            assert!(
                took < time * 3,
                "{call} waited {took:?}, its time was {time:?}"
            );
        }
        assert_eq!(first.join().ok(), Some(Ok(())), "the mount in progress");
    });
}
