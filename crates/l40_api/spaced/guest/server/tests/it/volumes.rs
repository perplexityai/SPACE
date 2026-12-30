//! Volume mount and unmount through the guest's bridge service, over a fake
//! of the system calls. No test here mounts anything.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use pplx_space_guest_capability::{GuestCapability, GuestCapabilityUnsupported};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::WaitReadyRequest;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::meta_client::MetaClient;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::volumes_client::VolumesClient;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::volumes_server::Volumes as _;
use pplx_space_spaced_guest_protocol::proto::platform::GuestOperation;
use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, MountVolumeRequest, UnmountVolumeRequest, UnmountVolumeResponse,
    VolumeAccess, VolumeMountEntry, VolumeOwner, VolumeSlotContent, VolumeSlotState,
};
use pplx_space_spaced_guest_protocol::{VolumeFailure, VolumeMountAftermath};
use pplx_space_spaced_guest_server::{GuestVolumes, SpacedGuestService, SpacedGuestServiceConfig};
use pplx_space_spaced_guest_volume_mount::{
    DeviceNumber, Found, MountEntry, UnmountError, VirtioDisk, VolumeSystem,
};
use prost::Message as _;
use tokio_util::sync::CancellationToken;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::guest_meta::duration_from_millis;
use crate::guest_service::{
    AWAY_TWICE, BridgeHostCall, HostVolumeSlots, NEVER_ANSWERED, NEVER_ANSWERED_HOLD, NO_VM_NAMED,
    VM_RUN_ID, connect_uds, create_guest_service_with, create_ready_guest_service_with,
    start_mock_bridge_host, start_mock_bridge_host_with_slots,
};

const FILESYSTEM: &str = "6f1f3c52-7d0b-4a8e-9a55-0d6f5a0c1b2e";
const VOLUME_ID: &str = "volume-a";
const ROOT: DeviceNumber = DeviceNumber {
    major: 254,
    minor: 0,
};
const SLOT_0: DeviceNumber = DeviceNumber {
    major: 254,
    minor: 16,
};

const BASE: &str = "/run/space-volumes/0";

/// The most volume calls the guest runs at one time.
const VOLUME_CALLS_AT_ONE_TIME: u32 = 8;

/// The most calls to the host that the guest runs at one time, without its
/// questions about volume slots.
const HOST_CALLS_AT_ONE_TIME: usize = 32;

/// The longest that the fake system holds a call. A test that passes lets
/// the call go long before. A test that fails may let nothing go, and the
/// runtime of a test ends only when the work it started has ended: so the
/// hold ends by itself, and the test ends and tells its failure.
const LONGEST_HOLD: Duration = Duration::from_secs(30);

/// A directory the guest holds: one of its own, or one of the volume.
#[derive(Debug)]
enum Folder {
    Guest(PathBuf),
    Volume(PathBuf),
}

#[derive(Default)]
struct State {
    /// The directories of the guest, and whether each has entries.
    folders: HashMap<PathBuf, bool>,
    mounts: Vec<MountEntry>,
    /// The mounts that were made, so each mount gets an id of its own.
    mounts_made: u64,
    binds_fail: bool,
    /// Every call of the system, by name, in order.
    calls: Vec<&'static str>,
}

impl State {
    /// Adds a mount to the table, with an id that no mount had before.
    fn add_mount(&mut self, path: &Path, device: DeviceNumber, shows: &Path) {
        self.mounts_made += 1;
        self.mounts.push(MountEntry {
            id: self.mounts_made,
            path: path.to_path_buf(),
            device,
            root: shows.to_path_buf(),
            read_only: false,
        });
    }
}

#[derive(Default)]
struct Gate {
    /// The call of the system that waits, by name.
    held: Option<&'static str>,
    entered: bool,
}

/// A guest with a root disk and one volume disk in slot 0.
#[derive(Clone, Default)]
struct FakeSystem {
    state: Arc<Mutex<State>>,
    /// Holds a call inside the system until the test lets it go.
    gate: Arc<(Mutex<Gate>, Condvar)>,
}

impl FakeSystem {
    fn with_used_folder(self, path: &str) -> Self {
        self.state().folders.insert(PathBuf::from(path), true);
        self
    }

    fn with_binds_that_fail(self) -> Self {
        self.state().binds_fail = true;
        self
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("fake system lock")
    }

    fn called(&self, name: &'static str) -> std::sync::MutexGuard<'_, State> {
        let mut state = self.state();
        state.calls.push(name);
        state
    }

    fn calls(&self, name: &str) -> usize {
        self.state()
            .calls
            .iter()
            .filter(|call| **call == name)
            .count()
    }

    fn all_calls(&self) -> usize {
        self.state().calls.len()
    }

    /// The mount table as a test names it: each row without its id, which
    /// says only which mount is which.
    fn mounts(&self) -> Vec<MountEntry> {
        let without_id = |mount: &MountEntry| MountEntry {
            id: 0,
            ..mount.clone()
        };
        self.state().mounts.iter().map(without_id).collect()
    }

    /// From here a call of that name waits inside the system.
    fn hold_calls_of(&self, name: &'static str) {
        self.gate.0.lock().expect("gate lock").held = Some(name);
    }

    fn a_call_is_held(&self) -> bool {
        self.gate.0.lock().expect("gate lock").entered
    }

    fn release_calls(&self) {
        self.gate.0.lock().expect("gate lock").held = None;
        self.gate.1.notify_all();
    }

    /// Waits here while a test holds the calls of that name, and no longer
    /// than [`LONGEST_HOLD`].
    fn pass_gate(&self, name: &'static str) {
        let (gate, released) = &*self.gate;
        let until = Instant::now() + LONGEST_HOLD;
        let mut gate = gate.lock().unwrap_or_else(PoisonError::into_inner);
        while gate.held == Some(name) {
            gate.entered = true;
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            gate = released
                .wait_timeout(gate, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

impl VolumeSystem for FakeSystem {
    type Folder = Folder;

    fn virtio_disks(&self) -> io::Result<Vec<VirtioDisk>> {
        let _state = self.called("virtio_disks");
        Ok(vec![
            VirtioDisk {
                name: "vda".into(),
                number: ROOT,
                bus_device: "virtio-mmio.0".into(),
            },
            VirtioDisk {
                name: "vdb".into(),
                number: SLOT_0,
                bus_device: "virtio-mmio.1".into(),
            },
        ])
    }

    fn root_disk(&self) -> io::Result<DeviceNumber> {
        let _state = self.called("root_disk");
        Ok(ROOT)
    }

    fn filesystem(&self, disk: &VirtioDisk) -> io::Result<Option<Uuid>> {
        let _state = self.called("filesystem");
        Ok((disk.number == SLOT_0).then(|| Uuid::try_parse(FILESYSTEM).expect("fixture UUID")))
    }

    fn mounts(&self) -> io::Result<Vec<MountEntry>> {
        Ok(self.called("mounts").mounts.clone())
    }

    /// No test here covers a mount with a later one, so a path leads into
    /// the newest mount at it.
    fn mount_at(&self, path: &Path) -> io::Result<Option<MountEntry>> {
        let state = self.called("mount_at");
        Ok(state
            .mounts
            .iter()
            .rfind(|mount| mount.path == path)
            .cloned())
    }

    fn find_folder(&self, path: &Path) -> io::Result<Found<Folder>> {
        let state = self.called("find_folder");
        Ok(match state.folders.get(path) {
            None => Found::Absent,
            Some(true) => Found::Used,
            Some(false) => Found::Empty(Folder::Guest(path.to_path_buf())),
        })
    }

    fn make_folder(&self, path: &Path) -> io::Result<Found<Folder>> {
        let mut state = self.called("make_folder");
        state.folders.insert(path.to_path_buf(), false);
        Ok(Found::Empty(Folder::Guest(path.to_path_buf())))
    }

    fn private_folder(&self, parent: &Path, name: &str) -> io::Result<Folder> {
        let _state = self.called("private_folder");
        Ok(Folder::Guest(parent.join(name)))
    }

    fn mount(&self, disk: &VirtioDisk, onto: &Folder) -> io::Result<()> {
        self.pass_gate("mount");
        let Folder::Guest(path) = onto else {
            return Err(io::Error::other("a mount onto a directory of a volume"));
        };
        let mut state = self.called("mount");
        state.add_mount(path, disk.number, Path::new("/"));
        Ok(())
    }

    fn mounted_root(&self, _disk: &VirtioDisk, _path: &Path) -> io::Result<Folder> {
        let _state = self.called("mounted_root");
        Ok(Folder::Volume(PathBuf::from("/")))
    }

    fn folder_below(
        &self,
        _root: &Folder,
        subpath: &Path,
        _made: &mut Vec<PathBuf>,
    ) -> io::Result<Option<Folder>> {
        let _state = self.called("folder_below");
        Ok(Some(Folder::Volume(Path::new("/").join(subpath))))
    }

    fn remove_below(&self, _root: &Folder, _subpath: &Path) -> io::Result<()> {
        let _state = self.called("remove_below");
        Ok(())
    }

    fn bind(&self, source: &Folder, onto: &Folder) -> io::Result<()> {
        let mut state = self.called("bind");
        let (Folder::Volume(shows), Folder::Guest(path)) = (source, onto) else {
            return Err(io::Error::other("not a bind of a volume onto the guest"));
        };
        if state.binds_fail {
            return Err(io::Error::other("injected"));
        }
        state.add_mount(path, SLOT_0, shows);
        Ok(())
    }

    /// As [`Self::mount_at`]: the newest mount at the path, from its parent.
    fn mount_place(&self, path: &Path) -> io::Result<Option<(Folder, u64)>> {
        let state = self.called("mount_place");
        let newest = state.mounts.iter().rfind(|mount| mount.path == path);
        Ok(path
            .parent()
            .zip(newest)
            .map(|(parent, mount)| (Folder::Guest(parent.to_path_buf()), mount.id)))
    }

    fn unmount(&self, parent: &Folder, name: &OsStr) -> Result<(), UnmountError> {
        self.pass_gate("unmount");
        let Folder::Guest(parent) = parent else {
            return Err(UnmountError::Other(io::Error::other(
                "an unmount in a directory of a volume",
            )));
        };
        let path = parent.join(name);
        let mut state = self.called("unmount");
        let top = state
            .mounts
            .iter()
            .rposition(|mount| mount.path == path)
            .ok_or_else(|| UnmountError::Other(io::Error::other("nothing mounted")))?;
        state.mounts.remove(top);
        Ok(())
    }

    fn device_free(&self, disk: &VirtioDisk) -> io::Result<bool> {
        let state = self.called("device_free");
        Ok(!state.mounts.iter().any(|mount| mount.device == disk.number))
    }
}

/// A ready guest on a bridge socket, with the given volume mounts. Its host
/// holds [`VOLUME_ID`] of attachment 1 in slot 0, which is what the requests of
/// these tests name, until a test changes `host_slots`.
struct Guest {
    channel: tonic::transport::Channel,
    agent: SpacedGuestService,
    shutdown: CancellationToken,
    service: tokio::task::JoinHandle<()>,
    host: tokio::task::JoinHandle<()>,
    host_slots: HostVolumeSlots,
    host_calls: Arc<Mutex<Vec<BridgeHostCall>>>,
    /// The connections that the host has accepted.
    host_connections: Arc<AtomicUsize>,
    _directory: tempfile::TempDir,
}

/// Whether the host of a guest can say what its volume slots hold.
#[derive(Clone, Copy)]
enum Host {
    SaysItsSlots,
    CannotSayItsSlots,
}

impl Guest {
    async fn start(volumes: Option<GuestVolumes>) -> Self {
        Self::start_with(|config| config.volumes = volumes).await
    }

    /// A guest whose config differs from the default one only by `adjust`.
    async fn start_with(adjust: impl FnOnce(&mut SpacedGuestServiceConfig)) -> Self {
        Self::start_on(Host::SaysItsSlots, adjust).await
    }

    async fn start_on(kind: Host, adjust: impl FnOnce(&mut SpacedGuestServiceConfig)) -> Self {
        let directory = tempfile::tempdir().expect("temp dir created");
        let host_socket = directory.path().join("spaced-bridge-host.sock");
        let guest_socket = directory.path().join("spaced-bridge-guest.sock");
        let host_slots = HostVolumeSlots::default();
        host_slots
            .lock()
            .expect("host slots lock")
            .insert(0, slot_content(VOLUME_ID, 1));
        let host_connections = Arc::<AtomicUsize>::default();
        let (host, host_calls) = match kind {
            Host::SaysItsSlots => {
                start_mock_bridge_host_with_slots(
                    host_socket.clone(),
                    host_slots.clone(),
                    host_connections.clone(),
                )
                .await
            }
            Host::CannotSayItsSlots => start_mock_bridge_host(host_socket.clone()).await,
        };
        let (service, shutdown) =
            create_ready_guest_service_with(host_socket, None, Some(guest_socket.clone()), adjust);
        let agent = service.clone();
        let service = tokio::spawn(async move { service.run().await.expect("service stopped") });
        Self {
            channel: connect_uds(guest_socket).await,
            agent,
            shutdown,
            service,
            host,
            host_slots,
            host_calls,
            host_connections,
            _directory: directory,
        }
    }

    /// Makes the host hold that in the slot, or nothing.
    fn host_holds(&self, slot: u32, content: Option<VolumeSlotContent>) {
        let mut slots = self.host_slots.lock().expect("host slots lock");
        match content {
            Some(content) => slots.insert(slot, content),
            None => slots.remove(&slot),
        };
    }

    /// The slots the guest asked its host about, in order.
    fn asked_slots(&self) -> Vec<u32> {
        let calls = self.host_calls.lock().expect("host calls lock");
        calls
            .iter()
            .filter_map(|call| match call {
                BridgeHostCall::VolumeSlot(request) => Some(request.slot),
                _ => None,
            })
            .collect()
    }

    fn volumes(&self) -> VolumesClient<tonic::transport::Channel> {
        VolumesClient::new(self.channel.clone())
    }

    /// The operations the guest tells the host it can do.
    async fn claimed_operations(&self) -> Vec<i32> {
        MetaClient::new(self.channel.clone())
            .wait_ready(WaitReadyRequest {
                host_contract_revision: 0,
                timeout: Some(duration_from_millis(100)),
            })
            .await
            .expect("wait ready response")
            .into_inner()
            .platform
            .expect("platform descriptor")
            .operations
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.service.await.expect("service joined");
        self.host.abort();
    }
}

async fn wait_until(what: &str, done: impl FnMut() -> bool) {
    assert!(came_true(done).await, "timed out waiting until {what}");
}

/// Whether it came true in the time. It never panics, so a test can let the
/// calls it holds go before it fails.
async fn came_true(mut done: impl FnMut() -> bool) -> bool {
    for _ in 0..1000 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

/// How long a test waits for what must not come. A call that does not wait
/// where it must comes over the local connection and takes its next step
/// within milliseconds, so the wrong order is seen well inside this time.
const MUST_NOT_COME: Duration = Duration::from_millis(500);

/// Whether it came true within that time. It never panics.
async fn came_within(time: Duration, mut done: impl FnMut() -> bool) -> bool {
    let until = Instant::now() + time;
    while Instant::now() < until {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    done()
}

/// The refusal of a call that the guest must refuse at once, or why there is
/// none. It never panics and does not wait for a call that waits in the
/// guest, so a test can let the calls it holds go before it fails.
async fn refusal<T>(call: impl Future<Output = Result<T, Status>>) -> Result<Status, &'static str> {
    match tokio::time::timeout(Duration::from_secs(2), call).await {
        Ok(Err(status)) => Ok(status),
        Ok(Ok(_)) => Err("was taken"),
        Err(_) => Err("got no answer: it waits in the guest"),
    }
}

fn mount_request(path: &str, access: VolumeAccess) -> MountVolumeRequest {
    MountVolumeRequest {
        slot: 0,
        filesystem_uuid: FILESYSTEM.into(),
        volume_id: VOLUME_ID.into(),
        vm_run_id: VM_RUN_ID.into(),
        attachment_id: attachment(1),
        entries: vec![VolumeMountEntry {
            path: path.into(),
            subpath: None,
            access: access as i32,
        }],
        time_left: None,
    }
}

fn unmount_request() -> UnmountVolumeRequest {
    UnmountVolumeRequest {
        slot: 0,
        volume_id: VOLUME_ID.into(),
        vm_run_id: VM_RUN_ID.into(),
        attachment_id: attachment(1),
        time_left: None,
    }
}

/// The id of an attachment of these tests, by its number.
fn attachment(number: u64) -> String {
    format!("55555555-0000-4000-8000-{number:012x}")
}

/// The slot holds that volume, and it may be mounted.
fn slot_content(volume_id: &str, number: u64) -> VolumeSlotContent {
    VolumeSlotContent {
        volume_id: volume_id.into(),
        attachment_id: attachment(number),
        state: VolumeSlotState::Mountable as i32,
    }
}

/// The slot holds that volume, and the host is taking it out.
fn leaving_content(volume_id: &str, number: u64) -> VolumeSlotContent {
    VolumeSlotContent {
        state: VolumeSlotState::Leaving as i32,
        ..slot_content(volume_id, number)
    }
}

const NOT_KNOWN: VolumeMountAftermath = VolumeMountAftermath {
    path_bound: None,
    undo_complete: None,
};

/// A mount of the slot's device that shows that directory of it, as
/// [`FakeSystem::mounts`] gives it: without the id of the mount.
fn mount_entry(path: &str, shows: &str) -> MountEntry {
    MountEntry {
        id: 0,
        path: PathBuf::from(path),
        device: SLOT_0,
        root: PathBuf::from(shows),
        read_only: false,
    }
}

#[tokio::test]
async fn the_bridge_mounts_the_disk_of_a_slot_at_each_path_and_unmounts_the_volume() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    let mut request = mount_request("/data", VolumeAccess::Write);
    request.entries.push(VolumeMountEntry {
        path: "/models".into(),
        subpath: Some("models/v1".into()),
        access: VolumeAccess::Write as i32,
    });

    guest.volumes().mount(request).await.expect("mount answer");
    assert_eq!(
        system.mounts(),
        vec![
            mount_entry(BASE, "/"),
            mount_entry("/data", "/"),
            mount_entry("/models", "/models/v1"),
        ]
    );

    guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect("unmount answer");
    assert_eq!(system.mounts(), vec![]);
    assert_eq!(system.calls("mount"), 1);
    assert_eq!(system.calls("bind"), 2);
    assert_eq!(system.calls("unmount"), 3);
    assert_eq!(system.calls("device_free"), 1);

    guest.stop().await;
}

#[tokio::test]
async fn an_entry_that_is_not_for_writing_is_refused_before_any_system_call() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let status = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Read))
        .await
        .expect_err("a read entry is refused");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::EntriesUnsupported)
    );
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        VolumeMountAftermath::from_status(&status),
        VolumeMountAftermath {
            path_bound: None,
            undo_complete: None,
        }
    );
    assert_eq!(system.all_calls(), 0);
    guest.stop().await;
}

/// The guest keeps no answer of the host: each mount and each unmount asks
/// the host for the slot the call names.
#[tokio::test]
async fn each_mount_and_unmount_asks_the_host_for_the_slot_of_the_call() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    let mount = || mount_request("/data", VolumeAccess::Write);

    guest.volumes().mount(mount()).await.expect("mount answer");
    guest.volumes().mount(mount()).await.expect("the repeat");
    guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect("unmount answer");
    assert_eq!(guest.asked_slots(), [0, 0, 0]);

    // Slot 3 holds the volume on the host and has no disk in the guest, so
    // the call is taken and then finds no device.
    guest.host_holds(3, Some(slot_content(VOLUME_ID, 1)));
    let status = guest
        .volumes()
        .unmount(UnmountVolumeRequest {
            slot: 3,
            ..unmount_request()
        })
        .await
        .expect_err("a slot with no disk");
    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::DeviceNotFound)
    );
    assert_eq!(guest.asked_slots(), [0, 0, 0, 3]);
    guest.stop().await;
}

/// The calls name [`VOLUME_ID`] of attachment 1. A host that holds anything else
/// in the slot takes neither a mount nor an unmount, and the guest calls no
/// system for them. A host at attachment 2 is the case of an older call that
/// comes after a newer one.
#[tokio::test]
async fn a_call_for_another_volume_or_attachment_than_the_host_holds_is_refused_and_calls_no_system()
 {
    let rows = [
        ("an empty slot", None),
        ("another volume", Some(slot_content("volume-b", 1))),
        ("a newer attachment", Some(slot_content(VOLUME_ID, 2))),
        (
            "an attachment the call is ahead of",
            Some(slot_content(VOLUME_ID, 0)),
        ),
    ];
    for (row, held) in rows {
        let system = FakeSystem::default();
        let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
        guest.host_holds(0, held);

        let mount = guest
            .volumes()
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
            .expect_err(row);
        let unmount = guest
            .volumes()
            .unmount(unmount_request())
            .await
            .expect_err(row);

        for status in [&mount, &unmount] {
            assert_eq!(
                VolumeFailure::from_status(status),
                Some(VolumeFailure::SlotMismatch),
                "{row}"
            );
            assert_eq!(status.code(), Code::FailedPrecondition, "{row}");
        }
        assert_eq!(
            VolumeMountAftermath::from_status(&mount),
            VolumeMountAftermath {
                path_bound: None,
                undo_complete: None,
            },
            "{row}"
        );
        assert_eq!(system.all_calls(), 0, "{row}");
        assert_eq!(guest.asked_slots(), [0, 0], "{row}");
        guest.stop().await;
    }
}

/// An unmount that is not taken leaves the mounts of the volume as they are.
#[tokio::test]
async fn an_unmount_the_host_does_not_take_leaves_every_mount() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("mount answer");
    let mounted = system.mounts();
    let calls = system.all_calls();
    guest.host_holds(0, Some(slot_content(VOLUME_ID, 2)));

    let status = guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect_err("an older unmount");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::SlotMismatch)
    );
    assert_eq!(system.mounts(), mounted);
    assert_eq!(mounted.len(), 2);
    assert_eq!(system.all_calls(), calls);
    guest.stop().await;
}

/// An unmount in the forms before this one. They name a path, and the later
/// of them a volume and a counter, where this form names the attachment.
#[derive(Clone, PartialEq, prost::Message)]
struct OlderUnmount {
    #[prost(uint32, tag = "1")]
    slot: u32,
    #[prost(string, tag = "2")]
    path: String,
    #[prost(string, tag = "3")]
    volume_id: String,
    #[prost(uint64, tag = "4")]
    counter: u64,
    #[prost(string, tag = "6")]
    vm_run_id: String,
}

/// Puts an [`OlderUnmount`] on the connection as an older caller does, so the
/// guest gets the fields that this form no longer has.
#[derive(Clone, Copy, Default)]
struct OlderCaller;

impl Codec for OlderCaller {
    type Encode = OlderUnmount;
    type Decode = UnmountVolumeResponse;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        *self
    }

    fn decoder(&mut self) -> Self {
        *self
    }
}

impl Encoder for OlderCaller {
    type Item = OlderUnmount;
    type Error = Status;

    fn encode(&mut self, unmount: OlderUnmount, to: &mut EncodeBuf<'_>) -> Result<(), Status> {
        unmount
            .encode(to)
            .map_err(|error| Status::internal(error.to_string()))
    }
}

impl Decoder for OlderCaller {
    type Item = UnmountVolumeResponse;
    type Error = Status;

    fn decode(&mut self, from: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        UnmountVolumeResponse::decode(from)
            .map(Some)
            .map_err(|error| Status::internal(error.to_string()))
    }
}

/// An unmount of an older form says by a path or a counter what it means, and
/// the guest reads neither. It must not take such a call as an unmount of
/// what the slot holds now: it refuses the call by what it does not name, and
/// asks no host, calls no system and leaves every mount. The mounts are the
/// ones an unmount can take off: the same slot is unmounted after that by a
/// call of this form.
#[tokio::test]
async fn an_unmount_of_an_older_form_with_a_path_is_refused_by_name_and_leaves_every_mount() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("mount answer");
    system
        .state()
        .add_mount(Path::new("/other"), ROOT, Path::new("/"));
    let mounted = system.mounts();
    assert_eq!(mounted.len(), 3);
    let calls = system.all_calls();
    let older = |path: &str, volume_id: &str, counter: u64, vm_run_id: &str| OlderUnmount {
        slot: 0,
        path: path.to_owned(),
        volume_id: volume_id.to_owned(),
        counter,
        vm_run_id: vm_run_id.to_owned(),
    };
    let rows = [
        (
            "the path of the volume",
            older("/data", VOLUME_ID, 1, ""),
            VolumeFailure::AttachmentIdInvalid,
        ),
        (
            "the path of another mount",
            older("/other", VOLUME_ID, 1, ""),
            VolumeFailure::AttachmentIdInvalid,
        ),
        (
            "a volume that was in the slot before",
            older("/data", "volume-b", 1, ""),
            VolumeFailure::AttachmentIdInvalid,
        ),
        (
            "the VM that runs, and a counter",
            older("/data", VOLUME_ID, 1, VM_RUN_ID),
            VolumeFailure::AttachmentIdInvalid,
        ),
        (
            "the VM that runs, and no volume",
            older("/data", "", 0, VM_RUN_ID),
            VolumeFailure::VolumeIdInvalid,
        ),
    ];

    for (row, unmount, expected) in rows {
        let mut caller = tonic::client::Grpc::new(guest.channel.clone());
        caller.ready().await.expect("connection to the guest");
        let answer = caller
            .unary(
                tonic::Request::new(unmount),
                "/space.spaced.bridge.guest.v1.Volumes/Unmount"
                    .parse()
                    .expect("path of the call"),
                OlderCaller,
            )
            .await;

        assert_eq!(system.mounts(), mounted, "{row}");
        assert_eq!(system.all_calls(), calls, "{row}");
        let status = answer.expect_err(row);
        assert_eq!(VolumeFailure::from_status(&status), Some(expected), "{row}");
        assert_eq!(status.code(), Code::InvalidArgument, "{row}");
    }
    assert_eq!(guest.asked_slots(), [0], "only the mount asked");

    guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect("an unmount of this form");
    assert_eq!(
        system.mounts(),
        [MountEntry {
            device: ROOT,
            ..mount_entry("/other", "/")
        }]
    );
    guest.stop().await;
}

/// A host that cannot say what its slots hold gives no answer. The guest then
/// takes nothing, and its reason asks for the same call again.
#[tokio::test]
async fn a_host_with_no_answer_gets_the_reason_that_asks_again_and_the_guest_calls_no_system() {
    let system = FakeSystem::default();
    let volumes = Some(GuestVolumes::new(system.clone()));
    let guest = Guest::start_on(Host::CannotSayItsSlots, |config| config.volumes = volumes).await;

    let mount = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect_err("a mount with no answer of the host");
    let unmount = guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect_err("an unmount with no answer of the host");

    for status in [&mount, &unmount] {
        assert_eq!(
            VolumeFailure::from_status(status),
            Some(VolumeFailure::SlotUnconfirmed)
        );
        assert_eq!(status.code(), Code::Aborted);
    }
    assert_eq!(
        VolumeMountAftermath::from_status(&mount),
        VolumeMountAftermath {
            path_bound: None,
            undo_complete: None,
        }
    );
    assert_eq!(system.all_calls(), 0);
    guest.stop().await;
}

/// The two facts of a failed mount travel beside its reason: here a path was
/// bound, or might have been, and the guest took every mount off again.
#[tokio::test]
async fn a_failed_mount_answers_what_it_left_in_the_guest_beside_its_reason() {
    let system = FakeSystem::default().with_binds_that_fail();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let status = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect_err("a bind that fails");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::MountFailed)
    );
    assert_eq!(
        VolumeMountAftermath::from_status(&status),
        VolumeMountAftermath {
            path_bound: Some(true),
            undo_complete: Some(true),
        }
    );
    assert_eq!(system.calls("bind"), 1);
    assert_eq!(system.calls("unmount"), 1);
    assert_eq!(system.mounts(), vec![]);
    guest.stop().await;
}

/// A mount is not left half done when its caller goes away: the work runs to
/// its end, and the caller's repeat of the same mount finds it done.
#[tokio::test]
async fn a_caller_that_goes_away_does_not_stop_a_mount_half_way() {
    let system = FakeSystem::default();
    system.hold_calls_of("mount");
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let mut client = guest.volumes();
    let call = tokio::spawn(async move {
        client
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
    });
    wait_until("the mount call is inside the system", || {
        system.a_call_is_held()
    })
    .await;
    call.abort();
    assert!(call.await.expect_err("the call was dropped").is_cancelled());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(system.mounts(), vec![]);

    system.release_calls();
    wait_until("the mount is made", || system.mounts().len() == 2).await;

    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("the same mount again");
    assert_eq!(system.calls("mount"), 1);
    assert_eq!(system.calls("unmount"), 0);
    guest.stop().await;
}

/// A mount says how long it may wait for its turn, and the guest answers
/// when that time ends. Here a mount is held inside the system, so it holds
/// its slot, and a second mount of the slot comes with a short time. It is
/// answered while the first is still held: with the reason that says it
/// mounted nothing, and with no word on what the slot's device shows, which
/// it did not read. The first mount ends as if it had been alone.
#[tokio::test]
async fn a_mount_whose_time_ends_before_its_turn_is_answered_and_mounts_nothing() {
    let system = FakeSystem::default();
    system.hold_calls_of("mount");
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let mut client = guest.volumes();
    let first = tokio::spawn(async move {
        client
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
    });
    let first_is_held = came_true(|| system.a_call_is_held()).await;
    let late = refusal(guest.volumes().mount(MountVolumeRequest {
        time_left: Some(duration_from_millis(50)),
        ..mount_request("/late", VolumeAccess::Write)
    }))
    .await;
    let asked_meanwhile = guest.asked_slots();
    system.release_calls();
    let first = first.await.expect("the first mount call ended");

    assert!(first_is_held, "the first mount is not in its mount call");
    let status = late.expect("a mount whose time ended while the first was held");
    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::DeadlineExceeded)
    );
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert_eq!(VolumeMountAftermath::from_status(&status), NOT_KNOWN);
    assert_eq!(asked_meanwhile, [0], "the first mount alone asked the host");
    first.expect("the first mount answers");
    assert_eq!(system.calls("mount"), 1, "the first mount alone");
    assert_eq!(system.mounts().len(), 2, "the first mount alone");
    guest.stop().await;
}

/// A check and an unmount say how long they may wait for their turn, as a
/// mount does. Here a mount is held inside the system, so it holds its slot
/// and the guest, and a check and an unmount of that slot come with a short
/// time. Each is answered while the mount is still held, with the reason
/// that says it did nothing: the system saw no call of either, and the
/// unmount did not ask the host.
#[tokio::test]
async fn a_check_and_an_unmount_whose_time_ends_before_their_turn_are_answered() {
    let system = FakeSystem::default();
    system.hold_calls_of("mount");
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let mut client = guest.volumes();
    let mount = tokio::spawn(async move {
        client
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
    });
    let mount_is_held = came_true(|| system.a_call_is_held()).await;
    let calls = system.all_calls();
    let check = refusal(guest.volumes().check_mount(CheckVolumeMountRequest {
        time_left: Some(duration_from_millis(50)),
        ..check_request("/late")
    }))
    .await;
    let unmount = refusal(guest.volumes().unmount(UnmountVolumeRequest {
        time_left: Some(duration_from_millis(50)),
        ..unmount_request()
    }))
    .await;
    let asked_meanwhile = guest.asked_slots();
    let calls_meanwhile = system.all_calls();
    system.release_calls();
    let mount = mount.await.expect("the mount call ended");

    assert!(mount_is_held, "the mount is not in its mount call");
    for (call, late) in [("check", check), ("unmount", unmount)] {
        let status = late.expect(call);
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::DeadlineExceeded),
            "{call}"
        );
        assert_eq!(status.code(), Code::DeadlineExceeded, "{call}");
    }
    assert_eq!(asked_meanwhile, [0], "the mount alone asked the host");
    assert_eq!(calls_meanwhile, calls, "a call of the check or the unmount");
    mount.expect("the mount answers");
    assert_eq!(system.mounts().len(), 2, "the mount alone");
    guest.stop().await;
}

/// The time of a call also bounds its question to the host. A host that never
/// answers is waited for that long and no longer, and the call gives back the
/// lock of its slot, so the next call of the slot goes on.
#[tokio::test]
async fn a_host_that_never_answers_is_not_waited_for_past_the_time_of_the_call() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    let time_left = Some(duration_from_millis(200));

    guest.host_holds(0, Some(slot_content(NEVER_ANSWERED, 1)));
    let mount = refusal(guest.volumes().mount(MountVolumeRequest {
        time_left,
        ..mount_request("/data", VolumeAccess::Write)
    }))
    .await;
    let unmount = refusal(guest.volumes().unmount(UnmountVolumeRequest {
        time_left,
        ..unmount_request()
    }))
    .await;
    for (call, late) in [("mount", mount), ("unmount", unmount)] {
        let status = late.expect(call);
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::DeadlineExceeded),
            "{call}"
        );
    }
    assert_eq!(guest.asked_slots(), [0, 0]);
    assert_eq!(system.all_calls(), 0);

    guest.host_holds(0, Some(slot_content(VOLUME_ID, 1)));
    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("the next mount of the slot");
    guest.stop().await;
}

/// A connection to the host on which a question is cut at the end of the
/// call's time is not used again: it may be what does not answer.
#[tokio::test]
async fn a_question_cut_at_the_time_of_the_call_drops_its_connection() {
    let guest = Guest::start(Some(GuestVolumes::new(FakeSystem::default()))).await;
    let mut client = guest.volumes();
    let request = || mount_request("/data", VolumeAccess::Write);
    client.mount(request()).await.expect("the first mount");
    let connections = guest.host_connections.load(Ordering::SeqCst);
    client.mount(request()).await.expect("the same mount again");
    assert_eq!(guest.host_connections.load(Ordering::SeqCst), connections);

    guest.host_holds(0, Some(slot_content(NEVER_ANSWERED, 1)));
    let late = refusal(guest.volumes().mount(MountVolumeRequest {
        time_left: Some(duration_from_millis(200)),
        ..mount_request("/data", VolumeAccess::Write)
    }))
    .await;
    assert!(late.is_ok(), "the question was not cut");
    guest.host_holds(0, Some(slot_content(VOLUME_ID, 1)));
    client
        .mount(request())
        .await
        .expect("the mount after the cut question");

    assert_eq!(
        guest.host_connections.load(Ordering::SeqCst),
        connections + 1
    );
    guest.stop().await;
}

/// The other calls to the host fill their bound, and the host answers none of
/// them. The guest still asks what a slot holds, so it takes a mount and an
/// unmount.
#[tokio::test]
async fn a_slot_question_is_asked_while_the_other_calls_to_the_host_fill_their_bound() {
    let guest = Guest::start(Some(GuestVolumes::new(FakeSystem::default()))).await;
    let never_answered =
        Duration::try_from(NEVER_ANSWERED_HOLD).expect("a time that is not negative");
    let held: Vec<_> = (0..HOST_CALLS_AT_ONE_TIME)
        .map(|_| {
            let agent = guest.agent.clone();
            tokio::spawn(async move { agent.request_host_active_for(never_answered).await })
        })
        .collect();
    wait_until("the host has each call", || {
        guest.host_calls.lock().expect("host calls lock").len() == HOST_CALLS_AT_ONE_TIME
    })
    .await;
    let over = guest
        .agent
        .request_host_active_for(Duration::from_secs(1))
        .await
        .expect_err("a call over the bound");
    assert_eq!(over.code(), Code::ResourceExhausted);

    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("the mount");
    guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect("the unmount");

    assert_eq!(guest.asked_slots(), [0, 0]);
    assert!(
        held.iter().all(|call| !call.is_finished()),
        "the bound was not full for the whole test"
    );
    for call in held {
        call.abort();
    }
    guest.stop().await;
}

/// The server behind the host is away for a moment when it restarts. The
/// guest asks again inside the time of its call, and the mount goes through.
#[tokio::test]
async fn a_host_that_is_away_for_a_moment_is_asked_again() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system))).await;
    guest.host_holds(0, Some(slot_content(AWAY_TWICE, 1)));

    guest
        .volumes()
        .mount(MountVolumeRequest {
            volume_id: AWAY_TWICE.into(),
            time_left: Some(duration_from_millis(9_000)),
            ..mount_request("/data", VolumeAccess::Write)
        })
        .await
        .expect("a mount asked again");

    assert_eq!(guest.asked_slots(), [0, 0, 0]);
    guest.stop().await;
}

/// A check reads the accounts of the guest in its turn too: one whose time
/// ends before that says so, also in a guest that has no default user.
#[tokio::test]
async fn a_check_out_of_time_has_not_looked_up_the_default_user() {
    let system = FakeSystem::default();
    system.hold_calls_of("mount");
    let volumes = GuestVolumes::new(system.clone());
    let guest = Guest::start_with(|config| {
        config.volumes = Some(volumes);
        config.default_operation_user =
            pplx_space_guest_process::GuestUserName::parse("__space_missing_user__")
                .expect("a valid user name");
    })
    .await;

    let mut client = guest.volumes();
    let mount = tokio::spawn(async move {
        client
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
    });
    let mount_is_held = came_true(|| system.a_call_is_held()).await;
    let check = refusal(guest.volumes().check_mount(CheckVolumeMountRequest {
        time_left: Some(duration_from_millis(50)),
        ..check_request("/late")
    }))
    .await;
    system.release_calls();
    let mount = mount.await.expect("the mount call ended");

    assert!(mount_is_held, "the mount is not in its mount call");
    assert_eq!(
        VolumeFailure::from_status(&check.expect("the check")),
        Some(VolumeFailure::DeadlineExceeded)
    );
    mount.expect("the mount answers");
    guest.stop().await;
}

/// Whether the guest refuses a check now because too many volume calls run.
/// `None` when the check has another answer or none in two seconds.
async fn a_check_is_over_the_bound(guest: &Guest) -> Option<bool> {
    let answer = tokio::time::timeout(
        Duration::from_secs(2),
        guest.volumes().check_mount(check_request("/free")),
    )
    .await
    .ok()?;
    match answer {
        Ok(_) => Some(false),
        Err(status) if status.code() == Code::ResourceExhausted => Some(true),
        Err(_) => None,
    }
}

/// The guest runs at most eight volume calls at one time. Here it takes
/// eight mounts: the mount of slot 0 is held inside its mount call, and the
/// mounts of seven other slots asked the host and wait behind it. Each call
/// over that is refused before any of its work, also after the eight callers
/// left, because the work of a caller that left still runs. When the work
/// ends the next call is taken, and the mount of slot 0 is made.
#[tokio::test]
async fn a_volume_call_over_the_bound_is_refused_before_any_work_until_a_call_that_runs_ends() {
    let system = FakeSystem::default();
    system.hold_calls_of("mount");
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    // Nothing from here to the line that lets the held work go may panic:
    // each thing that can go wrong is kept, and told after that line.
    let mount_of = |slot: u32| {
        let mut client = guest.volumes();
        tokio::spawn(async move {
            let request = MountVolumeRequest {
                slot,
                ..mount_request("/data", VolumeAccess::Write)
            };
            client.mount(request).await
        })
    };

    let mut callers = vec![mount_of(0)];
    let first_is_held = came_true(|| system.a_call_is_held()).await;
    for slot in 1..VOLUME_CALLS_AT_ONE_TIME {
        guest.host_holds(slot, Some(slot_content(VOLUME_ID, 1)));
        callers.push(mount_of(slot));
    }
    let each_asked = came_true(|| guest.asked_slots().len() == callers.len()).await;
    let calls = system.all_calls();

    let over_slot = VOLUME_CALLS_AT_ONE_TIME;
    guest.host_holds(over_slot, Some(slot_content(VOLUME_ID, 1)));
    let over = [
        refusal(guest.volumes().check_mount(check_request("/free"))).await,
        refusal(guest.volumes().mount(MountVolumeRequest {
            slot: over_slot,
            ..mount_request("/free", VolumeAccess::Write)
        }))
        .await,
        refusal(guest.volumes().unmount(UnmountVolumeRequest {
            slot: over_slot,
            ..unmount_request()
        }))
        .await,
    ];
    let asked_while_full = guest.asked_slots().len();
    let calls_while_full = system.all_calls();

    let mut each_caller_left = true;
    for caller in callers {
        caller.abort();
        each_caller_left &= caller.await.is_err_and(|ended| ended.is_cancelled());
    }
    // The gate holds the work, so the places stay taken while this looks.
    // A guest that gave a place back with its caller would take a check
    // within this time.
    let mut after_the_callers_left = Some(true);
    let until = Instant::now() + Duration::from_millis(300);
    while after_the_callers_left == Some(true) && Instant::now() < until {
        after_the_callers_left = a_check_is_over_the_bound(&guest).await;
    }

    // The held work is let go before a failure is told, so a failure does
    // not leave it waiting.
    system.release_calls();
    assert!(
        first_is_held,
        "the mount of slot 0 is not in its mount call"
    );
    assert!(each_asked, "not each of the eight mounts asked the host");
    assert!(
        each_caller_left,
        "a call ended before its caller left: it did not wait behind the held mount"
    );
    for (call, answer) in ["a check", "a mount", "an unmount"].into_iter().zip(over) {
        let status = answer.unwrap_or_else(|why| panic!("{call} over the bound {why}"));
        assert_eq!(status.code(), Code::ResourceExhausted, "{call}");
        assert!(
            pplx_space_common_grpc::is_refused_before_start(&status),
            "{call} says that none of its work started"
        );
        assert!(
            pplx_space_common_grpc::retry_after(&status).is_some(),
            "{call} says when to ask again"
        );
        assert_eq!(VolumeFailure::from_status(&status), None, "{call}");
    }
    assert_eq!(asked_while_full, 8, "a call over the bound asked the host");
    assert_eq!(
        calls_while_full, calls,
        "a call over the bound called the system"
    );
    assert_eq!(
        after_the_callers_left,
        Some(true),
        "the place of a caller that left was given back before its work ended"
    );

    let mut over_the_bound = Some(true);
    for _ in 0..1000 {
        over_the_bound = a_check_is_over_the_bound(&guest).await;
        if over_the_bound != Some(true) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        over_the_bound,
        Some(false),
        "a call after the work ended is taken"
    );
    wait_until("the mount of slot 0 is made", || system.mounts().len() == 2).await;
    assert_eq!(
        system.mounts(),
        vec![mount_entry(BASE, "/"), mount_entry("/data", "/")]
    );
    guest.stop().await;
}

/// A mount of the claim of an unmount in progress waits for that unmount
/// and then mounts nothing, also when the host says the whole time that the
/// volume may be mounted. Here the unmount is held inside the system, so it
/// holds the slot, and the mount comes then. The first step of a mount that
/// has the slot is its question to the host. So a mount that did not wait
/// for the slot asks inside the unmount, and the test sees that question;
/// such a mount would also find no unmount that is done, and would mount
/// the volume again when the unmount has ended. A mount that waits asks
/// after the unmount, finds it done, and is refused.
#[tokio::test]
async fn a_mount_that_waits_for_the_unmount_of_its_claim_is_refused_and_mounts_nothing() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("mount answer");
    system.hold_calls_of("unmount");

    let mut client = guest.volumes();
    let unmount = tokio::spawn(async move { client.unmount(unmount_request()).await });
    let unmount_is_held = came_true(|| system.a_call_is_held()).await;
    let mut client = guest.volumes();
    let mount = tokio::spawn(async move {
        client
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
    });
    // The unmount is in its unmount call, so until it is let go each
    // question to the host after the second is the mount's.
    let asked_inside = came_within(MUST_NOT_COME, || {
        mount.is_finished() || guest.asked_slots().len() > 2
    })
    .await;
    system.release_calls();
    let unmounted = unmount.await.expect("the unmount call ended");
    let mounted = mount.await.expect("the mount call ended");

    assert!(unmount_is_held, "the unmount is not in its unmount call");
    assert!(
        !asked_inside,
        "the mount did not wait for the unmount in progress of its slot"
    );
    unmounted.expect("the unmount answers");
    let status = mounted.expect_err("the mount after the unmount of its claim");
    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::SlotLeaving)
    );
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(
        status.message(),
        "the guest unmounted the volume of this attachment; a mount needs a new attachment id"
    );
    assert_eq!(VolumeMountAftermath::from_status(&status), NOT_KNOWN);
    assert_eq!(guest.asked_slots(), [0, 0, 0]);
    assert_eq!(system.calls("mount"), 1, "the first mount alone");
    assert_eq!(system.calls("bind"), 1, "the first mount alone");
    assert_eq!(system.mounts(), vec![]);
    guest.stop().await;
}

/// An unmount is taken of a volume that is leaving its slot, and so is its
/// repeat. A mount of that volume is not, and calls no system.
#[tokio::test]
async fn a_volume_that_is_leaving_its_slot_is_unmounted_also_twice_and_is_not_mounted() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect("mount answer");
    guest.host_holds(0, Some(leaving_content(VOLUME_ID, 1)));

    for row in ["the unmount", "its repeat"] {
        guest.volumes().unmount(unmount_request()).await.expect(row);
        assert_eq!(system.mounts(), vec![], "{row}");
    }
    assert_eq!(system.calls("unmount"), 2, "the repeat took nothing off");
    let calls = system.all_calls();

    let status = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect_err("a mount of a volume that is leaving");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::SlotLeaving)
    );
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(VolumeMountAftermath::from_status(&status), NOT_KNOWN);
    assert_eq!(system.all_calls(), calls);
    assert_eq!(system.mounts(), vec![]);
    assert_eq!(guest.asked_slots(), [0, 0, 0, 0]);
    guest.stop().await;
}

/// A host that names the volume and the attachment and does not say whether
/// the volume may be mounted, or says it with a word this guest does not
/// know, gave no answer: the guest takes neither call and calls no system.
#[tokio::test]
async fn a_host_that_does_not_say_whether_the_volume_may_be_mounted_gave_no_answer() {
    for (row, state) in [("no word", 0), ("a word the guest does not know", 99)] {
        let system = FakeSystem::default();
        let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
        guest.host_holds(
            0,
            Some(VolumeSlotContent {
                state,
                ..slot_content(VOLUME_ID, 1)
            }),
        );

        let mount = guest
            .volumes()
            .mount(mount_request("/data", VolumeAccess::Write))
            .await
            .expect_err(row);
        let unmount = guest
            .volumes()
            .unmount(unmount_request())
            .await
            .expect_err(row);

        for status in [&mount, &unmount] {
            assert_eq!(
                VolumeFailure::from_status(status),
                Some(VolumeFailure::SlotUnconfirmed),
                "{row}"
            );
            assert_eq!(status.code(), Code::Aborted, "{row}");
        }
        assert_eq!(
            VolumeMountAftermath::from_status(&mount),
            NOT_KNOWN,
            "{row}"
        );
        assert_eq!(system.all_calls(), 0, "{row}");
        guest.stop().await;
    }
}

/// A host that does not name the VM it runs, as one from before that field,
/// gave no answer, whatever it says of the slot.
#[tokio::test]
async fn a_host_that_names_no_vm_run_gave_no_answer() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    guest.host_holds(0, Some(slot_content(NO_VM_NAMED, 1)));

    let mount = guest
        .volumes()
        .mount(MountVolumeRequest {
            volume_id: NO_VM_NAMED.into(),
            vm_run_id: String::new(),
            ..mount_request("/data", VolumeAccess::Write)
        })
        .await
        .expect_err("a mount");
    let unmount = guest
        .volumes()
        .unmount(UnmountVolumeRequest {
            volume_id: NO_VM_NAMED.into(),
            vm_run_id: String::new(),
            ..unmount_request()
        })
        .await
        .expect_err("an unmount");

    for status in [mount, unmount] {
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::SlotUnconfirmed)
        );
        assert_eq!(status.code(), Code::Aborted);
    }
    assert_eq!(system.all_calls(), 0);
    guest.stop().await;
}

#[tokio::test]
async fn a_refusal_of_the_guest_state_keeps_its_reason_and_mounts_nothing() {
    let system = FakeSystem::default().with_used_folder("/data");
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let status = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect_err("a used folder is refused");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::PathNotEmpty)
    );
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(
        VolumeMountAftermath::from_status(&status),
        VolumeMountAftermath {
            path_bound: Some(false),
            undo_complete: Some(true),
        }
    );
    assert_eq!(system.calls("mount"), 0);
    assert_eq!(system.calls("make_folder"), 0);
    assert_eq!(system.mounts(), vec![]);
    guest.stop().await;
}

#[tokio::test]
async fn a_protected_path_is_refused_before_any_system_call() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let status = guest
        .volumes()
        .mount(mount_request("/etc/data", VolumeAccess::Write))
        .await
        .expect_err("a protected path is refused");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::PathReserved)
    );
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(system.all_calls(), 0);
    guest.stop().await;
}

/// Each row is a call that does not say which volume it is for, or which
/// attachment.
#[tokio::test]
async fn a_call_that_names_no_volume_or_no_attachment_is_refused_before_any_system_call() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    let rows = [
        ("", attachment(1), VolumeFailure::VolumeIdInvalid),
        (VOLUME_ID, String::new(), VolumeFailure::AttachmentIdInvalid),
    ];

    for (volume_id, attachment_id, expected) in rows {
        let mount = guest
            .volumes()
            .mount(MountVolumeRequest {
                volume_id: volume_id.into(),
                attachment_id: attachment_id.clone(),
                ..mount_request("/data", VolumeAccess::Write)
            })
            .await
            .expect_err("a mount for no volume is refused");
        let unmount = guest
            .volumes()
            .unmount(UnmountVolumeRequest {
                volume_id: volume_id.into(),
                attachment_id: attachment_id.clone(),
                ..unmount_request()
            })
            .await
            .expect_err("an unmount for no volume is refused");

        for status in [mount, unmount] {
            assert_eq!(VolumeFailure::from_status(&status), Some(expected));
            assert_eq!(status.code(), Code::InvalidArgument);
        }
        assert_eq!(system.all_calls(), 0);
    }
    guest.stop().await;
}

#[tokio::test]
async fn a_guest_that_is_not_ready_refuses_and_calls_no_system() {
    let directory = tempfile::tempdir().expect("temp dir created");
    let system = FakeSystem::default();
    let volumes = GuestVolumes::new(system.clone());
    // `run` marks the guest ready, so the service is asked without it.
    let (service, _shutdown) = create_guest_service_with(
        directory.path().join("spaced-bridge-host.sock"),
        None,
        None,
        |config| config.volumes = Some(volumes),
    );

    let status = service
        .mount(tonic::Request::new(mount_request(
            "/data",
            VolumeAccess::Write,
        )))
        .await
        .expect_err("a guest that is not ready refuses");
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), "guest_not_ready");
    assert_eq!(VolumeFailure::from_status(&status), None);

    let status = service
        .unmount(tonic::Request::new(unmount_request()))
        .await
        .expect_err("a guest that is not ready refuses");
    assert_eq!(status.message(), "guest_not_ready");
    assert_eq!(system.all_calls(), 0);
}

/// A Linux guest that is given no other volumes serves the calls. The host
/// says that the slot is empty, so the calls are refused on that answer and
/// touch no mount of the machine that runs the test.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_linux_guest_serves_the_volume_calls_by_default() {
    let guest = Guest::start_with(|_| {}).await;
    guest.host_holds(0, None);

    let mount = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect_err("the slot is empty");
    let unmount = guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect_err("the slot is empty");

    for status in [mount, unmount] {
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::SlotMismatch),
            "{status:?}"
        );
    }
    assert_eq!(guest.asked_slots(), [0, 0]);
    guest.stop().await;
}

#[tokio::test]
async fn a_guest_without_volumes_names_the_capability_and_does_not_claim_it() {
    let guest = Guest::start(None).await;

    let status = guest
        .volumes()
        .mount(mount_request("/data", VolumeAccess::Write))
        .await
        .expect_err("a guest without volumes refuses");
    assert_eq!(
        GuestCapabilityUnsupported::from_status(&status).map(|refusal| refusal.capability),
        Some(GuestCapability::VolumeMount)
    );

    let status = guest
        .volumes()
        .unmount(unmount_request())
        .await
        .expect_err("a guest without volumes refuses");
    assert_eq!(
        GuestCapabilityUnsupported::from_status(&status).map(|refusal| refusal.capability),
        Some(GuestCapability::VolumeMount)
    );

    assert!(
        !guest
            .claimed_operations()
            .await
            .contains(&(GuestOperation::VolumeMount as i32))
    );
    guest.stop().await;
}

// The guest serves the calls and does not yet say so. A host calls only a
// guest that names the operation, so no host calls this one.
#[tokio::test]
async fn a_guest_with_volumes_does_not_claim_volume_mount() {
    let guest = Guest::start(Some(GuestVolumes::new(FakeSystem::default()))).await;

    assert!(
        !guest
            .claimed_operations()
            .await
            .contains(&(GuestOperation::VolumeMount as i32))
    );
    guest.stop().await;
}

// The same for the config a guest starts with when nothing is set.
#[tokio::test]
async fn a_guest_with_its_default_config_does_not_claim_volume_mount() {
    let guest = Guest::start_with(|_| {}).await;

    assert!(
        !guest
            .claimed_operations()
            .await
            .contains(&(GuestOperation::VolumeMount as i32))
    );
    guest.stop().await;
}

fn check_request(path: &str) -> CheckVolumeMountRequest {
    CheckVolumeMountRequest {
        entries: vec![VolumeMountEntry {
            path: path.into(),
            subpath: None,
            access: VolumeAccess::Write as i32,
        }],
        time_left: None,
    }
}

#[tokio::test]
async fn the_bridge_checks_a_mount_path_and_changes_nothing() {
    let system = FakeSystem::default().with_used_folder("/used");
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    guest
        .volumes()
        .check_mount(check_request("/data"))
        .await
        .expect("check answer");
    assert_eq!(system.calls("mounts"), 1);
    assert_eq!(system.calls("find_folder"), 1);
    assert_eq!(system.all_calls(), 2);

    let status = guest
        .volumes()
        .check_mount(check_request("/used"))
        .await
        .expect_err("a used folder is refused");
    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::PathNotEmpty)
    );
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(system.calls("mounts"), 2);
    assert_eq!(system.calls("find_folder"), 2);
    assert_eq!(system.all_calls(), 4);
    assert_eq!(system.mounts(), vec![]);
    guest.stop().await;
}

#[tokio::test]
async fn a_check_of_a_protected_path_is_refused_before_any_system_call() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;

    let status = guest
        .volumes()
        .check_mount(check_request("/etc/data"))
        .await
        .expect_err("a protected path is refused");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::PathReserved)
    );
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(system.all_calls(), 0);
    guest.stop().await;
}

#[tokio::test]
async fn a_guest_that_is_not_ready_refuses_a_check_and_calls_no_system() {
    let directory = tempfile::tempdir().expect("temp dir created");
    let system = FakeSystem::default();
    let volumes = GuestVolumes::new(system.clone());
    // `run` marks the guest ready, so the service is asked without it.
    let (service, _shutdown) = create_guest_service_with(
        directory.path().join("spaced-bridge-host.sock"),
        None,
        None,
        |config| config.volumes = Some(volumes),
    );

    let status = service
        .check_mount(tonic::Request::new(check_request("/data")))
        .await
        .expect_err("a guest that is not ready refuses");

    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), "guest_not_ready");
    assert_eq!(VolumeFailure::from_status(&status), None);
    assert_eq!(system.all_calls(), 0);
}

#[tokio::test]
async fn a_guest_without_volumes_names_the_capability_for_a_check() {
    let guest = Guest::start(None).await;

    let status = guest
        .volumes()
        .check_mount(check_request("/data"))
        .await
        .expect_err("a guest without volumes refuses");

    assert_eq!(
        GuestCapabilityUnsupported::from_status(&status).map(|refusal| refusal.capability),
        Some(GuestCapability::VolumeMount)
    );
    guest.stop().await;
}

/// The test guest runs a process with no user as the user of the test. The
/// same check again gives the same answer and changes nothing.
#[tokio::test]
async fn a_check_answers_the_uid_and_gid_of_the_default_user() {
    let system = FakeSystem::default();
    let guest = Guest::start(Some(GuestVolumes::new(system.clone()))).await;
    // The owner is the account's uid and its primary group, which need not
    // be the group this process runs with.
    let account = nix::unistd::User::from_uid(nix::unistd::Uid::current())
        .expect("the account of the test user is looked up")
        .expect("the test user has an account");
    let owner = Some(VolumeOwner {
        uid: account.uid.as_raw(),
        gid: account.gid.as_raw(),
    });

    for _ in 0..2 {
        let answer = guest
            .volumes()
            .check_mount(check_request("/data"))
            .await
            .expect("check answer")
            .into_inner();

        assert_eq!(answer.owner, owner);
    }

    assert_eq!(system.calls("mounts"), 2);
    assert_eq!(system.calls("find_folder"), 2);
    assert_eq!(system.all_calls(), 4);
    assert_eq!(system.mounts(), vec![]);
    guest.stop().await;
}

#[tokio::test]
async fn a_guest_with_no_default_user_refuses_a_check_and_calls_no_system() {
    let directory = tempfile::tempdir().expect("temp dir created");
    let system = FakeSystem::default();
    let volumes = GuestVolumes::new(system.clone());
    let (service, _shutdown) = create_guest_service_with(
        directory.path().join("spaced-bridge-host.sock"),
        None,
        None,
        |config| {
            config.volumes = Some(volumes);
            config.default_operation_user =
                pplx_space_guest_process::GuestUserName::parse("__space_missing_user__")
                    .expect("a valid user name");
        },
    );
    service.ready();

    let status = service
        .check_mount(tonic::Request::new(check_request("/data")))
        .await
        .expect_err("a guest with no default user refuses");

    assert_eq!(
        VolumeFailure::from_status(&status),
        Some(VolumeFailure::DefaultUserNotFound)
    );
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(system.all_calls(), 0);
}
