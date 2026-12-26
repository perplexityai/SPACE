use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::MutexGuard;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::Deserialize as _;
use serde_json::{Value, json};

use super::*;
use crate::volume_slot::record::{
    Kept, OperationRecord, RecordError, RecordFile, RecordStore, StoreError,
};
use crate::volume_slot::volumes::{
    AttachInput, AttachVolume, DetachInput, DetachVolume, DiskAfter, GuestError, GuestMount,
    GuestUnmount, GuestVolumes, RecordedAccess, RecordedHold, RestoreError, SandboxVolumes,
    SlotAnswer, SlotHolder, SlotReader, VolumeAttachOutcome, VolumeDetachOutcome, recorded_hold,
};

mod slot_reader;

const SANDBOX: &str = "sandbox-1";

const UUID: &str = "0b0e5c8a-7a51-4c0e-9d59-3d1f6a2b4c11";
const RECORD_WRITE: &str = "record write";
const RECORD: [&str; 1] = [RECORD_WRITE];
const COUNTER_WRITE: &str = "counter write";
const COUNTER: [&str; 1] = [COUNTER_WRITE];
const MARK_WRITE: &str = "attached-once write";
const MARK: [&str; 1] = [MARK_WRITE];
const CHECK: [&str; 1] = ["guest check /mnt/data"];
const MOUNT: [&str; 1] =
    ["guest mount slot=1 uuid=0b0e5c8a-7a51-4c0e-9d59-3d1f6a2b4c11 path=/mnt/data subpath=None"];
const UNMOUNT: [&str; 1] = ["guest unmount slot=1 volume=data path=/mnt/data"];
const RELEASE: [&str; 1] = ["release"];

/// The record of one volume, in memory. It notes each write among the
/// calls, so that a test sees what the node did before and after it.
#[derive(Clone)]
struct NotedStore {
    calls: Shared,
    bytes: Arc<Mutex<Option<Vec<u8>>>>,
    counter: Arc<Mutex<Option<Vec<u8>>>>,
    // The answers to the writes of the operation.
    writes: Answers,
    counter_writes: Answers,
    marked: Arc<AtomicBool>,
    mark_writes: Answers,
    // While set, a write of the operation that fails does so late: its
    // bytes are to be seen all the same.
    late: Arc<AtomicBool>,
}

impl NotedStore {
    fn bytes(&self) -> MutexGuard<'_, Option<Vec<u8>>> {
        self.bytes.lock().unwrap()
    }

    fn counter(&self) -> MutexGuard<'_, Option<Vec<u8>>> {
        self.counter.lock().unwrap()
    }
}

impl RecordStore for NotedStore {
    fn read(&self, kept: Kept) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(match kept {
            Kept::Operation => self.bytes().clone(),
            Kept::Counter => self.counter().clone(),
        })
    }

    fn write(&mut self, kept: Kept, bytes: &[u8]) -> Result<(), StoreError> {
        if kept == Kept::Counter {
            note(&self.calls, COUNTER_WRITE.to_owned());
            if next(&self.counter_writes) != Answer::Fine {
                return Err(io::Error::other("the record's disk is full").into());
            }
            *self.counter() = Some(bytes.to_vec());
            return Ok(());
        }
        note(&self.calls, RECORD_WRITE.to_owned());
        if next(&self.writes) != Answer::Fine {
            if self.late.load(Ordering::SeqCst) {
                *self.bytes() = Some(bytes.to_vec());
            }
            return Err(io::Error::other("the record's disk is full").into());
        }
        *self.bytes() = Some(bytes.to_vec());
        Ok(())
    }

    fn attached_once(&self) -> Result<bool, StoreError> {
        Ok(self.marked.load(Ordering::SeqCst))
    }

    fn mark_attached_once(&mut self) -> Result<(), StoreError> {
        note(&self.calls, MARK_WRITE.to_owned());
        if next(&self.mark_writes) != Answer::Fine {
            return Err(io::Error::other("the record's disk is full").into());
        }
        self.marked.store(true, Ordering::SeqCst);
        Ok(())
    }

    // Not among the calls: a sync writes nothing.
    fn sync(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

/// What the node keeps of one volume: the operation, the counter and the
/// mark.
#[derive(Debug, Eq, PartialEq)]
struct KeptOfVolume {
    operation: Option<Vec<u8>>,
    counter: Option<Vec<u8>>,
    attached_once: bool,
}

#[derive(Default)]
struct FakeGuest {
    calls: Shared,
    not_empty: Arc<Mutex<Vec<String>>>,
    checks: Answers,
    mounts: Answers,
    unmounts: Answers,
    // While set, a mount does not answer.
    parked: Arc<AtomicBool>,
    // What is mounted at each path: the slot and the volume of the disk.
    mounted: Mounted,
    // While a reader is set, the guest asks it in each call and notes the
    // answer.
    reader: Arc<Mutex<Option<SlotReader>>>,
    asked: Arc<Mutex<Vec<(&'static str, SlotAnswer)>>>,
}

type Mounted = Arc<Mutex<BTreeMap<String, (u8, String)>>>;

impl FakeGuest {
    fn ask(&self, call: &'static str, slot: u8) {
        if let Some(reader) = self.reader.lock().unwrap().as_ref() {
            let answer = reader.answer(slot);
            self.asked.lock().unwrap().push((call, answer));
        }
    }

    fn holds_files(&self, path: &str) -> bool {
        self.not_empty
            .lock()
            .unwrap()
            .iter()
            .any(|full| full == path)
    }
}

async fn guest_answer(answers: &Answers) -> Result<(), GuestError> {
    match next(answers) {
        Answer::Fine => Ok(()),
        Answer::Fails => Err(GuestError::Failed("mount-failed".to_owned())),
        Answer::Hangs => std::future::pending().await,
    }
}

impl GuestVolumes for FakeGuest {
    async fn check_path(&self, path: &str) -> Result<(), GuestError> {
        note(&self.calls, format!("guest check {path}"));
        if self.holds_files(path) {
            return Err(GuestError::PathNotEmpty);
        }
        guest_answer(&self.checks).await
    }

    async fn mount(&self, mount: &GuestMount) -> Result<(), GuestError> {
        self.ask("mount", mount.slot);
        note(
            &self.calls,
            format!(
                "guest mount slot={} uuid={} path={} subpath={:?}",
                mount.slot, mount.filesystem_uuid, mount.path, mount.subpath
            ),
        );
        while self.parked.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        guest_answer(&self.mounts).await?;
        let mut mounted = self.mounted.lock().unwrap();
        mounted.insert(mount.path.clone(), (mount.slot, mount.volume_id.clone()));
        Ok(())
    }

    // As the trait says: only the mount of the named disk goes.
    async fn unmount(&self, unmount: &GuestUnmount) -> Result<(), GuestError> {
        let (slot, volume, path) = (unmount.slot, &unmount.volume_id, &unmount.path);
        let line = format!("guest unmount slot={slot} volume={volume} path={path}");
        note(&self.calls, line);
        self.ask("unmount", slot);
        guest_answer(&self.unmounts).await?;
        let mut mounted = self.mounted.lock().unwrap();
        if mounted.get(path) == Some(&(slot, volume.clone())) {
            mounted.remove(path);
        }
        Ok(())
    }
}

struct Volumes {
    calls: Shared,
    reopens: Answers,
    not_empty: Arc<Mutex<Vec<String>>>,
    checks: Answers,
    mounts: Answers,
    unmounts: Answers,
    parked: Arc<AtomicBool>,
    mounted: Mounted,
    reader: Arc<Mutex<Option<SlotReader>>>,
    asked: Arc<Mutex<Vec<(&'static str, SlotAnswer)>>>,
    record_writes: Answers,
    counter_writes: Answers,
    mark_writes: Answers,
    late_writes: Arc<AtomicBool>,
    stores: BTreeMap<String, NotedStore>,
    volumes: SandboxVolumes<FakeHost, FakeHypervisor, FakeGuest>,
}

impl Volumes {
    /// The record of `volume`, as each call of the node opens it.
    fn record(&mut self, volume: &str) -> OperationRecord<NotedStore> {
        let store = self
            .stores
            .entry(volume.to_owned())
            .or_insert_with(|| NotedStore {
                calls: self.calls.clone(),
                bytes: Arc::default(),
                counter: Arc::default(),
                writes: self.record_writes.clone(),
                counter_writes: self.counter_writes.clone(),
                marked: Arc::default(),
                mark_writes: self.mark_writes.clone(),
                late: self.late_writes.clone(),
            });
        OperationRecord::new(store.clone())
    }

    /// Whether `volume` is marked as attached once.
    fn attached_once(&mut self, volume: &str) -> bool {
        self.record(volume).attached_once().unwrap()
    }

    /// All that the node keeps of `volume`.
    fn kept(&mut self, volume: &str) -> KeptOfVolume {
        let attached_once = self.attached_once(volume);
        let store = &self.stores[volume];
        KeptOfVolume {
            operation: store.bytes().clone(),
            counter: store.counter().clone(),
            attached_once,
        }
    }

    /// What the record of `volume` holds.
    fn written(&self, volume: &str) -> Value {
        let bytes = self.stores[volume].bytes().clone();
        serde_json::from_slice(&bytes.unwrap()).unwrap()
    }

    async fn try_attach(
        &mut self,
        request: &AttachVolume,
        disk: Box<FakeBackend>,
    ) -> Result<VolumeAttachOutcome, RecordError> {
        let mut record = self.record(&request.volume_id);
        self.volumes
            .attach_volume(request, &request.volume_id, disk, &mut record)
            .await
    }

    async fn attach(
        &mut self,
        request: &AttachVolume,
        disk: Box<FakeBackend>,
    ) -> VolumeAttachOutcome {
        self.try_attach(request, disk).await.unwrap()
    }

    async fn try_detach(
        &mut self,
        request: &DetachVolume,
    ) -> Result<VolumeDetachOutcome, RecordError> {
        let mut record = self.record(&request.volume_id);
        self.volumes.detach_volume(request, &mut record).await
    }

    async fn detach(&mut self, request: &DetachVolume) -> VolumeDetachOutcome {
        self.try_detach(request).await.unwrap()
    }

    /// The slot and the volume of the disk that the guest has at `path`.
    fn mounted_at(&self, path: &str) -> Option<(u8, String)> {
        self.mounted.lock().unwrap().get(path).cloned()
    }

    /// What the record of `volume` says that a sandbox holds.
    fn hold(&mut self, volume: &str) -> Option<RecordedHold> {
        let recorded = self.record(volume).recorded().unwrap()?;
        recorded_hold(&recorded).unwrap()
    }

    /// The node starts again while the sandbox runs: it keeps the records
    /// and nothing else, and takes what each record holds.
    fn restart(&mut self, slots: u8) {
        let mut stores = std::mem::take(&mut self.stores);
        *self = volumes(slots);
        for store in stores.values_mut() {
            store.calls = self.calls.clone();
            store.writes = self.record_writes.clone();
            store.counter_writes = self.counter_writes.clone();
            store.mark_writes = self.mark_writes.clone();
            store.late = self.late_writes.clone();
        }
        self.stores = stores;
        let names: Vec<String> = self.stores.keys().cloned().collect();
        for volume in names {
            if let Some(hold) = self.hold(&volume) {
                let disk = backend(&self.calls);
                self.volumes.restore(&hold, &hold.volume_id, disk).unwrap();
            }
        }
    }
}

/// The sandbox [`SANDBOX`] with `count` empty slots.
fn volumes(count: u8) -> Volumes {
    volumes_of(SANDBOX, count)
}

/// A sandbox with `count` empty slots, a guest that does each step and a
/// record that takes each write.
fn volumes_of(sandbox_id: &str, count: u8) -> Volumes {
    let Fixture {
        calls,
        reopens,
        slots,
        ..
    } = sandbox(count);
    let guest = FakeGuest {
        calls: calls.clone(),
        ..FakeGuest::default()
    };
    Volumes {
        calls,
        reopens,
        not_empty: guest.not_empty.clone(),
        checks: guest.checks.clone(),
        mounts: guest.mounts.clone(),
        unmounts: guest.unmounts.clone(),
        parked: guest.parked.clone(),
        mounted: guest.mounted.clone(),
        reader: guest.reader.clone(),
        asked: guest.asked.clone(),
        record_writes: Answers::default(),
        counter_writes: Answers::default(),
        mark_writes: Answers::default(),
        late_writes: Arc::default(),
        stores: BTreeMap::new(),
        volumes: SandboxVolumes::new(sandbox_id, slots, guest),
    }
}

/// Operation `number` of `volume`: write access in `slot`, mounted at
/// `/mnt/<volume>`.
fn attach(number: u64, volume: &str, slot: u8) -> AttachVolume {
    AttachVolume {
        operation_id: format!("op-{number}"),
        counter: number,
        volume_id: volume.to_owned(),
        slot,
        access: DiskAccess::Write,
        path: format!("/mnt/{volume}"),
        subpath: None,
        filesystem_uuid: UUID.to_owned(),
    }
}

/// Operation `number` of `volume`: a detach of what operation `attach` put
/// into slot 1.
fn detach(number: u64, volume: &str, attach: u64) -> DetachVolume {
    DetachVolume {
        operation_id: format!("op-{number}"),
        counter: number,
        volume_id: volume.to_owned(),
        slot: 1,
        path: format!("/mnt/{volume}"),
        attach_operation_id: format!("op-{attach}"),
    }
}

const NO_CALLS: Vec<String> = Vec::new();

/// The calls on the guest, the jail, the hypervisor and the disk: all calls
/// but the writes of the record, of the counter and of the mark.
fn steps(calls: &Shared) -> Vec<String> {
    log(calls)
        .into_iter()
        .filter(|line| line != RECORD_WRITE && line != COUNTER_WRITE && line != MARK_WRITE)
        .collect()
}

/// A refusal of the record in a word.
fn refusal<O: std::fmt::Debug>(answer: Result<O, RecordError>) -> &'static str {
    match answer.unwrap_err() {
        RecordError::Stale { .. } => "stale",
        RecordError::Reused => "reused",
        RecordError::Write(_) => "write",
        RecordError::NoVolume | RecordError::NotBegun | RecordError::Unreadable(_) => "other",
    }
}

#[tokio::test]
async fn attach_puts_the_disk_into_the_slot_and_then_mounts_it_in_the_guest() {
    let mut sandbox = volumes(2);
    let mut request = attach(1, "data", 1);
    request.subpath = Some("logs".to_owned());
    let disk = backend(&sandbox.calls);

    let outcome = sandbox.attach(&request, disk).await;

    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    assert_eq!(outcome.disk(), DiskAfter::InUse);
    let mount = format!("guest mount slot=1 uuid={UUID} path=/mnt/data subpath=Some(\"logs\")");
    assert_eq!(
        steps(&sandbox.calls),
        lines(&[&CHECK, &ATTACH, &[mount.as_str()]])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);

    // A save of the paused sandbox reaches the disk.
    sandbox.volumes.flush_paused().unwrap();
    assert_eq!(count(&sandbox.calls, "flush"), 1);
}

#[tokio::test]
async fn a_command_is_written_before_its_first_step_and_its_answer_after_the_last() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);

    sandbox.attach(&attach(1, "data", 1), disk).await;

    // The counter, then the command, then the steps, then the answer. The
    // volume is marked after the guest's check and before the first step
    // that connects the disk.
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &RECORD, &CHECK, &MARK, &ATTACH, &MOUNT, &RECORD])
    );
    assert!(sandbox.attached_once("data"));
    // The record names the slot, and then the answer.
    assert_eq!(
        sandbox.written("data"),
        json!({
            "counter": 1,
            "operation_id": "op-1",
            "steps": {"attach": {
                "input": {
                    "sandbox_id": SANDBOX,
                    "volume_id": "data",
                    "slot": 1,
                    "access": "write",
                    "path": "/mnt/data",
                    "subpath": null,
                    "filesystem_uuid": UUID,
                },
                "progress": {"finished": "attached"},
            }},
        })
    );

    clear(&sandbox.calls);
    sandbox.detach(&detach(2, "data", 1)).await;

    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &RECORD, &UNMOUNT, &PUT_BACK, &RELEASE, &RECORD])
    );
    assert_eq!(
        sandbox.written("data"),
        json!({
            "counter": 2,
            "operation_id": "op-2",
            "steps": {"detach": {
                "input": {
                    "sandbox_id": SANDBOX,
                    "volume_id": "data",
                    "slot": 1,
                    "path": "/mnt/data",
                    "attach_operation_id": "op-1",
                },
                "progress": {"finished": "detached"},
            }},
        })
    );

    // The detach does not take the mark back, and the next attach of the
    // volume does not write it again.
    assert!(sandbox.attached_once("data"));
    clear(&sandbox.calls);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(3, "data", 1), disk).await;
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &RECORD, &CHECK, &ATTACH, &MOUNT, &RECORD])
    );
    assert!(sandbox.attached_once("data"));
}

struct Refusal {
    name: &'static str,
    slots: u8,
    request: AttachVolume,
    read_only: bool,
    path_holds_files: bool,
    outcome: VolumeAttachOutcome,
    disk: DiskAfter,
    calls: &'static [&'static str],
}

/// A refusal of a request for a writable disk and a path without files.
fn row(
    name: &'static str,
    slots: u8,
    request: AttachVolume,
    outcome: VolumeAttachOutcome,
    calls: &'static [&'static str],
) -> Refusal {
    Refusal {
        name,
        slots,
        request,
        read_only: false,
        path_holds_files: false,
        outcome,
        disk: DiskAfter::NeverConnected,
        calls,
    }
}

#[tokio::test]
async fn each_refusal_puts_no_disk_at_a_path_and_mounts_nothing() {
    let read = AttachVolume {
        access: DiskAccess::Read,
        ..attach(2, "data", 1)
    };
    let rows = [
        row(
            "no slots",
            0,
            attach(2, "data", 0),
            VolumeAttachOutcome::NoSlots,
            &[],
        ),
        row(
            "no such slot",
            2,
            attach(2, "data", 2),
            VolumeAttachOutcome::SlotOutOfRange,
            &[],
        ),
        row(
            "slot taken",
            2,
            attach(2, "data", 0),
            VolumeAttachOutcome::SlotTaken,
            &[],
        ),
        Refusal {
            disk: DiskAfter::InUse,
            ..row(
                "volume already attached",
                2,
                attach(2, "held", 1),
                VolumeAttachOutcome::VolumeAlreadyAttached {
                    disk: DiskAfter::InUse,
                },
                &[],
            )
        },
        Refusal {
            path_holds_files: true,
            ..row(
                "path not empty",
                2,
                attach(2, "data", 1),
                VolumeAttachOutcome::PathNotEmpty,
                &CHECK,
            )
        },
        Refusal {
            read_only: true,
            ..row(
                "read-only disk",
                2,
                attach(2, "data", 1),
                VolumeAttachOutcome::ReadOnlyDisk,
                &["guest check /mnt/data", "prepare", "release"],
            )
        },
        row(
            "read access",
            2,
            read,
            VolumeAttachOutcome::ReadAccessUnsupported,
            &["guest check /mnt/data", "prepare", "release"],
        ),
    ];
    for refusal in rows {
        let name = refusal.name;
        let mut sandbox = volumes(refusal.slots);
        if refusal.slots > 0 {
            let held = backend(&sandbox.calls);
            sandbox.attach(&attach(1, "held", 0), held).await;
        }
        if refusal.path_holds_files {
            sandbox
                .not_empty
                .lock()
                .unwrap()
                .push("/mnt/data".to_owned());
        }
        clear(&sandbox.calls);
        let mut disk = backend(&sandbox.calls);
        disk.read_only = refusal.read_only;

        let outcome = sandbox.attach(&refusal.request, disk).await;

        assert_eq!(outcome, refusal.outcome, "{name}");
        assert_eq!(outcome.disk(), refusal.disk, "{name}");
        assert_eq!(steps(&sandbox.calls), lines(&[refusal.calls]), "{name}");
        assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty, "{name}");

        // The refusal is the written answer of the command.
        clear(&sandbox.calls);
        let again = backend(&sandbox.calls);
        let outcome = sandbox.attach(&refusal.request, again).await;
        assert_eq!(outcome, refusal.outcome, "{name}");
        assert_eq!(log(&sandbox.calls), NO_CALLS, "{name}");
    }
}

#[tokio::test]
async fn an_attach_that_ends_before_the_disk_connects_does_not_mark_the_volume() {
    let mut sandbox = volumes(2);

    // No such slot.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 7), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotOutOfRange);

    // The path holds files.
    sandbox
        .not_empty
        .lock()
        .unwrap()
        .push("/mnt/data".to_owned());
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::PathNotEmpty);
    sandbox.not_empty.lock().unwrap().clear();

    // The guest does not check the path.
    answer(&sandbox.checks, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(3, "data", 1), disk).await;
    let disk = DiskAfter::NeverConnected;
    assert_eq!(outcome, VolumeAttachOutcome::MountFailed { disk });

    assert_eq!(count(&sandbox.calls, MARK_WRITE), 0);
    assert_eq!(count(&sandbox.calls, "prepare"), 0);
    assert!(!sandbox.attached_once("data"));
    for slot in [0, 1] {
        assert_eq!(sandbox.volumes.slot_state(slot), SlotState::Empty);
    }
}

#[tokio::test]
async fn a_volume_that_cannot_be_marked_gets_no_disk() {
    let mut sandbox = volumes(2);
    answer(&sandbox.mark_writes, &[Answer::Fails]);
    let request = attach(1, "data", 1);
    let disk = backend(&sandbox.calls);

    let outcome = sandbox.attach(&request, disk).await;

    // No step on the jail, the hypervisor or the disk, and no mount.
    let disk = DiskAfter::NeverConnected;
    let failed = VolumeAttachOutcome::DeviceAttachFailed { disk };
    assert_eq!(outcome, failed);
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &RECORD, &CHECK, &MARK, &RECORD])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    assert!(!sandbox.attached_once("data"));

    // The answer is written: the command gets it again and nothing is done.
    clear(&sandbox.calls);
    let disk = backend(&sandbox.calls);
    assert_eq!(sandbox.attach(&request, disk).await, failed);
    assert_eq!(log(&sandbox.calls), NO_CALLS);

    // The slot and the volume are free for the next operation, which
    // marks the volume and connects the disk.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &RECORD, &CHECK, &MARK, &ATTACH, &MOUNT, &RECORD])
    );
    assert!(sandbox.attached_once("data"));
}

#[tokio::test]
async fn a_mark_stays_when_the_disk_then_does_not_connect() {
    let mut sandbox = volumes(2);
    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Prepare;

    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;

    let never = DiskAfter::NeverConnected;
    assert_eq!(
        outcome,
        VolumeAttachOutcome::DeviceAttachFailed { disk: never }
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    // The mark was durable before the step that failed, and it is not
    // taken back: it errs towards "may hold data".
    assert_eq!(count(&sandbox.calls, MARK_WRITE), 1);
    assert!(sandbox.attached_once("data"));
}

#[tokio::test]
async fn an_older_attach_after_a_newer_command_marks_nothing_and_changes_nothing() {
    // The newer command is a detach of a volume that no slot holds, so the
    // volume has a record and no mark.
    let mut sandbox = volumes(2);
    sandbox.detach(&detach(5, "data", 4)).await;
    let before = sandbox.kept("data");
    assert!(!before.attached_once);
    clear(&sandbox.calls);

    let disk = backend(&sandbox.calls);
    let older = sandbox.try_attach(&attach(3, "data", 1), disk).await;

    assert_eq!(refusal(older), "stale");
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.kept("data"), before);
    for slot in [0, 1] {
        assert_eq!(sandbox.volumes.slot_state(slot), SlotState::Empty);
    }

    // The newer commands are an attach and its detach: the volume is
    // marked and free. The older attach changes neither.
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(6, "data", 1), disk).await;
    sandbox.detach(&detach(7, "data", 6)).await;
    let before = sandbox.kept("data");
    assert!(before.attached_once);
    clear(&sandbox.calls);

    let disk = backend(&sandbox.calls);
    let older = sandbox.try_attach(&attach(6, "data", 0), disk).await;

    assert_eq!(refusal(older), "stale");
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.kept("data"), before);
    for slot in [0, 1] {
        assert_eq!(sandbox.volumes.slot_state(slot), SlotState::Empty);
    }
}

#[tokio::test]
async fn a_guest_that_cannot_check_the_path_fails_the_mount_before_the_disk_connects() {
    let mut sandbox = volumes(2);
    answer(&sandbox.checks, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);

    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;

    let disk = DiskAfter::NeverConnected;
    assert_eq!(outcome, VolumeAttachOutcome::MountFailed { disk });
    assert_eq!(steps(&sandbox.calls), lines(&[&CHECK]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn a_failed_slot_step_mounts_nothing_and_says_whether_the_disk_was_at_the_path() {
    // The disk cannot be prepared: it never was at the path.
    let mut sandbox = volumes(2);
    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Prepare;
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    let never = DiskAfter::NeverConnected;
    assert_eq!(
        outcome,
        VolumeAttachOutcome::DeviceAttachFailed { disk: never }
    );
    assert_eq!(count(&sandbox.calls, "guest mount"), 0);

    // The hypervisor does not open it and gets the placeholder back.
    answer(&sandbox.reopens, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "data", 1), disk).await;
    let out = DiskAfter::Disconnected;
    assert_eq!(
        outcome,
        VolumeAttachOutcome::DeviceAttachFailed { disk: out }
    );
    assert_eq!(count(&sandbox.calls, "guest mount"), 0);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);

    // The hypervisor answers neither time: the slot stays taken.
    clear(&sandbox.calls);
    answer(&sandbox.reopens, &[Answer::Fails, Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(3, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Unknown);
    assert_eq!(outcome.disk(), DiskAfter::Unknown);
    assert_eq!(steps(&sandbox.calls), lines(&[&CHECK, &ATTACH, &PUT_BACK]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);

    // A detach that names the attach takes the disk out.
    clear(&sandbox.calls);
    let outcome = sandbox.detach(&detach(4, "data", 3)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(
        steps(&sandbox.calls),
        lines(&[&UNMOUNT, &PUT_BACK, &RELEASE])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn a_failed_guest_mount_takes_the_disk_out_again() {
    let mut sandbox = volumes(2);
    answer(&sandbox.mounts, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);

    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;

    // The guest saw the disk, and the hypervisor serves the placeholder.
    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeAttachOutcome::MountFailed { disk });
    assert!(outcome.disk().disconnected());
    assert!(!outcome.disk().never_exposed());
    assert_eq!(
        steps(&sandbox.calls),
        lines(&[&CHECK, &ATTACH, &MOUNT, &UNMOUNT, &PUT_BACK, &RELEASE])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);

    // The slot and the volume are free for another operation.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
}

#[tokio::test]
async fn a_failed_mount_keeps_its_slot_until_the_cleanup_is_confirmed() {
    // (name, the step of the cleanup that fails, calls of the cleanup, slot)
    let rows: [(&str, bool, &[&str], SlotState); 2] = [
        ("no unmount", true, &UNMOUNT, SlotState::Attached),
        (
            "no answer of the hypervisor",
            false,
            &[
                "guest unmount slot=1 volume=data path=/mnt/data",
                "unbind /slot_1.img",
                "reopen slot_1 /slot_1.img",
            ],
            SlotState::Unconfirmed,
        ),
    ];
    for (name, unmount_fails, cleanup, state) in rows {
        let mut sandbox = volumes(2);
        answer(&sandbox.mounts, &[Answer::Fails]);
        if unmount_fails {
            answer(&sandbox.unmounts, &[Answer::Fails]);
        } else {
            answer(&sandbox.reopens, &[Answer::Fine, Answer::Fails]);
        }
        let disk = backend(&sandbox.calls);

        let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;

        let disk = DiskAfter::Unknown;
        assert_eq!(outcome, VolumeAttachOutcome::MountFailed { disk }, "{name}");
        assert!(!outcome.disk().disconnected(), "{name}");
        assert_eq!(
            steps(&sandbox.calls),
            lines(&[&CHECK, &ATTACH, &MOUNT, cleanup]),
            "{name}"
        );
        assert_eq!(count(&sandbox.calls, "release"), 0, "{name}");
        assert_eq!(sandbox.volumes.slot_state(1), state, "{name}");

        // Neither the slot nor the volume is given to another operation.
        clear(&sandbox.calls);
        let other = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(2, "other", 1), other).await;
        assert_eq!(outcome, VolumeAttachOutcome::SlotTaken, "{name}");
        let again = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(3, "data", 0), again).await;
        // The refusal says "in use" only of a slot that is certain.
        let disk = if state == SlotState::Attached {
            DiskAfter::InUse
        } else {
            DiskAfter::Unknown
        };
        assert_eq!(
            outcome,
            VolumeAttachOutcome::VolumeAlreadyAttached { disk },
            "{name}"
        );
        assert_eq!(outcome.disk(), disk, "{name}");
        assert_eq!(steps(&sandbox.calls), NO_CALLS, "{name}");

        // A detach finishes the cleanup and frees both.
        let outcome = sandbox.detach(&detach(4, "data", 1)).await;
        assert_eq!(outcome, VolumeDetachOutcome::Detached, "{name}");
        assert_eq!(outcome.disk(), DiskAfter::Disconnected, "{name}");
        assert_eq!(
            steps(&sandbox.calls),
            lines(&[&UNMOUNT, &PUT_BACK, &RELEASE]),
            "{name}"
        );
        assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty, "{name}");
    }
}

#[tokio::test]
async fn a_command_that_comes_again_gets_its_written_answer_and_nothing_is_done() {
    let mut sandbox = volumes(2);
    let attached = attach(1, "data", 1);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attached, disk).await;
    answer(&sandbox.mounts, &[Answer::Fails]);
    let failed = attach(1, "other", 0);
    let disk = backend(&sandbox.calls);
    let first_failed = sandbox.attach(&failed, disk).await;
    clear(&sandbox.calls);

    // An attach that finished.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attached, disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);

    // An attach that failed.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&failed, disk).await;
    assert_eq!(outcome, first_failed);
    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeAttachOutcome::MountFailed { disk });
    assert_eq!(log(&sandbox.calls), NO_CALLS);

    // A detach.
    let detached = detach(2, "data", 1);
    sandbox.detach(&detached).await;
    clear(&sandbox.calls);
    let outcome = sandbox.detach(&detached).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);

    // The attach from before the detach is an older operation by now: it
    // is refused, and the empty slot stays empty.
    let disk = backend(&sandbox.calls);
    let older = sandbox.try_attach(&attached, disk).await;
    assert_eq!(refusal(older), "stale");
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn a_command_that_the_record_refuses_is_not_run() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(2, "data", 1), disk).await;
    clear(&sandbox.calls);

    // The operation's ID and counter with another slot.
    let disk = backend(&sandbox.calls);
    let other = sandbox.try_attach(&attach(2, "data", 0), disk).await;
    assert_eq!(refusal(other), "reused");

    // An operation from before the one the record holds.
    let disk = backend(&sandbox.calls);
    let older = sandbox.try_attach(&attach(1, "data", 0), disk).await;
    assert_eq!(refusal(older), "stale");
    let older = sandbox.try_detach(&detach(1, "data", 2)).await;
    assert_eq!(refusal(older), "stale");

    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.volumes.slot_state(0), SlotState::Empty);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);

    // A detach, and then its ID and counter for another attachment.
    sandbox.detach(&detach(3, "data", 2)).await;
    clear(&sandbox.calls);
    let other = sandbox.try_detach(&detach(3, "data", 1)).await;
    assert_eq!(refusal(other), "reused");
    assert_eq!(log(&sandbox.calls), NO_CALLS);
}

#[tokio::test]
async fn a_command_that_cannot_be_written_is_not_run() {
    let mut sandbox = volumes(2);
    answer(&sandbox.record_writes, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);

    let refused = sandbox.try_attach(&attach(1, "data", 1), disk).await;

    assert_eq!(refusal(refused), "write");
    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER, &RECORD]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);

    // The same for a detach: the disk stays in.
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    clear(&sandbox.calls);
    answer(&sandbox.record_writes, &[Answer::Fails]);
    let refused = sandbox.try_detach(&detach(2, "data", 1)).await;
    assert_eq!(refusal(refused), "write");
    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER, &RECORD]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
}

#[tokio::test]
async fn a_counter_that_cannot_be_written_runs_no_command_and_gives_no_answer() {
    let mut sandbox = volumes(2);
    answer(&sandbox.counter_writes, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);

    let refused = sandbox.try_attach(&attach(1, "data", 1), disk).await;

    // The command is not written either.
    assert_eq!(refusal(refused), "write");
    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER]));
    assert_eq!(sandbox.record("data").recorded().unwrap(), None);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);

    // A command that the node refuses because the volume is held: with no
    // counter on disk the node does not give that answer.
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    let record = sandbox.written("data");
    clear(&sandbox.calls);
    answer(&sandbox.counter_writes, &[Answer::Fails, Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let refused = sandbox.try_attach(&attach(2, "data", 0), disk).await;
    assert_eq!(refusal(refused), "write");
    let refused = sandbox.try_detach(&detach(3, "data", 2)).await;
    assert_eq!(refusal(refused), "write");

    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER, &COUNTER]));
    assert_eq!(sandbox.written("data"), record);
    assert_eq!(sandbox.record("data").highest_counter().unwrap(), 1);
    assert_eq!(sandbox.volumes.slot_state(0), SlotState::Empty);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
}

#[tokio::test]
async fn the_cleanup_of_a_failed_mount_is_new_under_the_mounts_id_and_a_raised_counter() {
    let mut sandbox = volumes(2);
    // The mount fails, and so does the node's own cleanup of it.
    answer(&sandbox.mounts, &[Answer::Fails]);
    answer(&sandbox.unmounts, &[Answer::Fails]);
    let mount = attach(1, "data", 1);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&mount, disk).await;
    let disk = DiskAfter::Unknown;
    assert_eq!(outcome, VolumeAttachOutcome::MountFailed { disk });
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
    clear(&sandbox.calls);

    // The cleanup pass: the mount's operation ID, the counter raised by one.
    let cleanup = DetachVolume {
        operation_id: mount.operation_id.clone(),
        ..detach(2, "data", 1)
    };
    let outcome = sandbox.detach(&cleanup).await;

    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &RECORD, &UNMOUNT, &PUT_BACK, &RELEASE, &RECORD])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    assert_eq!(sandbox.record("data").highest_counter().unwrap(), 2);
    let written = sandbox.written("data");
    assert_eq!(written["counter"], json!(2));
    assert_eq!(written["operation_id"], json!("op-1"));
    assert_eq!(
        written["steps"]["detach"]["progress"],
        json!({"finished": "detached"})
    );
    assert_eq!(written["steps"].get("attach"), None);

    // The cleanup again is a repeat. The mount is not: it was replaced.
    clear(&sandbox.calls);
    let outcome = sandbox.detach(&cleanup).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    let disk = backend(&sandbox.calls);
    let late = sandbox.try_attach(&mount, disk).await;
    assert_eq!(refusal(late), "stale");
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn an_answer_that_cannot_be_written_is_unknown_now_and_when_asked_again() {
    let mut sandbox = volumes(2);
    let request = attach(1, "data", 1);
    // The command is written, the answer is not.
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    let disk = backend(&sandbox.calls);

    let outcome = sandbox.attach(&request, disk).await;

    // The guest has the disk, and the node says that it does not know.
    assert_eq!(outcome, VolumeAttachOutcome::Unknown);
    assert_eq!(steps(&sandbox.calls), lines(&[&CHECK, &ATTACH, &MOUNT]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);

    clear(&sandbox.calls);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&request, disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Unknown);
    assert_eq!(log(&sandbox.calls), NO_CALLS);

    // The slot is held until a detach. Its answer is not written either.
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    let cleanup = detach(2, "data", 1);
    let outcome = sandbox.detach(&cleanup).await;
    assert_eq!(outcome, VolumeDetachOutcome::Unknown);
    assert_eq!(
        steps(&sandbox.calls),
        lines(&[&UNMOUNT, &PUT_BACK, &RELEASE])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    assert_eq!(sandbox.detach(&cleanup).await, VolumeDetachOutcome::Unknown);

    // A new detach finds the slot empty and says so.
    let outcome = sandbox.detach(&detach(3, "data", 1)).await;
    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
}

#[tokio::test(start_paused = true)]
async fn an_attach_dropped_at_any_step_answers_unknown_and_a_detach_cleans_up() {
    let wait = Duration::from_secs(1);
    let never_in = VolumeDetachOutcome::AttachmentNotFound {
        disk: DiskAfter::Disconnected,
    };
    let take_out: &[&str] = &[
        "guest unmount slot=1 volume=data path=/mnt/data",
        "unbind /slot_1.img",
        "reopen slot_1 /slot_1.img",
        "release",
    ];
    // (the step that never answers, the slot after it, the answer of the
    // detach, the steps of the detach)
    let rows: [(&str, SlotState, VolumeDetachOutcome, &[&str]); 3] = [
        ("path check", SlotState::Empty, never_in, &[]),
        (
            "hypervisor",
            SlotState::Unconfirmed,
            VolumeDetachOutcome::Detached,
            take_out,
        ),
        (
            "guest mount",
            SlotState::Attached,
            VolumeDetachOutcome::Detached,
            take_out,
        ),
    ];
    for (name, state, cleaned, cleanup) in rows {
        let mut sandbox = volumes(2);
        let request = attach(1, "data", 1);
        let hangs = match name {
            "path check" => &sandbox.checks,
            "hypervisor" => &sandbox.reopens,
            _ => &sandbox.mounts,
        };
        answer(hangs, &[Answer::Hangs]);

        // The caller gives up while the step does not answer.
        let disk = backend(&sandbox.calls);
        let call = sandbox.try_attach(&request, disk);
        tokio::time::timeout(wait, call).await.unwrap_err();
        clear(&sandbox.calls);

        // The same command again is not run a second time.
        let disk = backend(&sandbox.calls);
        let outcome = sandbox.attach(&request, disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Unknown, "{name}");
        assert_eq!(log(&sandbox.calls), NO_CALLS, "{name}");
        assert_eq!(sandbox.volumes.slot_state(1), state, "{name}");

        // A detach as the second command of the same operation.
        let cleanup_command = DetachVolume {
            operation_id: request.operation_id.clone(),
            counter: request.counter,
            volume_id: request.volume_id.clone(),
            slot: request.slot,
            path: request.path.clone(),
            attach_operation_id: request.operation_id.clone(),
        };
        let outcome = sandbox.detach(&cleanup_command).await;
        assert_eq!(outcome, cleaned, "{name}");
        assert!(outcome.disk().disconnected(), "{name}");
        assert_eq!(steps(&sandbox.calls), lines(&[cleanup]), "{name}");
        assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty, "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_detach_that_was_dropped_answers_unknown_and_a_new_one_finishes() {
    let wait = Duration::from_secs(1);
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;

    // The caller gives up while the guest does not answer.
    let dropped = detach(2, "data", 1);
    answer(&sandbox.unmounts, &[Answer::Hangs]);
    let call = sandbox.try_detach(&dropped);
    tokio::time::timeout(wait, call).await.unwrap_err();
    clear(&sandbox.calls);

    let outcome = sandbox.detach(&dropped).await;
    assert_eq!(outcome, VolumeDetachOutcome::Unknown);
    assert_eq!(outcome.disk(), DiskAfter::Unknown);
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);

    // A new detach takes the disk out.
    let outcome = sandbox.detach(&detach(3, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(
        steps(&sandbox.calls),
        lines(&[&UNMOUNT, &PUT_BACK, &RELEASE])
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn detach_unmounts_in_the_guest_before_it_takes_the_disk_out() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    clear(&sandbox.calls);

    // A guest that does not unmount keeps the disk: no slot step.
    answer(&sandbox.unmounts, &[Answer::Fails]);
    let outcome = sandbox.detach(&detach(2, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::UnmountFailed);
    assert_eq!(outcome.disk(), DiskAfter::InUse);
    assert_eq!(steps(&sandbox.calls), lines(&[&UNMOUNT]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
    // The slot was certain before, and the record says so still.
    assert!(sandbox.hold("data").unwrap().confirmed);

    // A hypervisor that does not answer leaves the disk's place unknown.
    clear(&sandbox.calls);
    answer(&sandbox.reopens, &[Answer::Fails]);
    let outcome = sandbox.detach(&detach(3, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::DeviceDetachFailed);
    assert_eq!(outcome.disk(), DiskAfter::Unknown);
    assert_eq!(steps(&sandbox.calls), lines(&[&UNMOUNT, &PUT_BACK]));
    assert_eq!(count(&sandbox.calls, "release"), 0);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);

    // Then the whole order: unmount, placeholder, hypervisor, release.
    clear(&sandbox.calls);
    let outcome = sandbox.detach(&detach(4, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(
        steps(&sandbox.calls),
        lines(&[&UNMOUNT, &PUT_BACK, &RELEASE])
    );
}

/// A sandbox whose slot 1 holds `data` and is not certain: by an attach
/// that was dropped while the hypervisor did not answer, or by a detach
/// that the hypervisor did not answer. Also the counter of the next command.
async fn unconfirmed(by_attach: bool) -> (Volumes, u64) {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    let next = if by_attach {
        answer(&sandbox.reopens, &[Answer::Hangs]);
        let dropped = attach(1, "data", 1);
        let call = sandbox.try_attach(&dropped, disk);
        tokio::time::timeout(Duration::from_secs(1), call)
            .await
            .unwrap_err();
        2
    } else {
        sandbox.attach(&attach(1, "data", 1), disk).await;
        answer(&sandbox.reopens, &[Answer::Fails]);
        let outcome = sandbox.detach(&detach(2, "data", 1)).await;
        assert_eq!(outcome, VolumeDetachOutcome::DeviceDetachFailed);
        3
    };
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);
    assert!(!sandbox.hold("data").unwrap().confirmed);
    clear(&sandbox.calls);
    (sandbox, next)
}

async fn failed_unmount_on_an_unconfirmed_slot(by_attach: bool) {
    let (mut sandbox, next) = unconfirmed(by_attach).await;

    // The guest did not unmount, and the node does not know whether the
    // hypervisor serves the disk: no answer says "in use" of this slot.
    answer(&sandbox.unmounts, &[Answer::Fails]);
    let outcome = sandbox.detach(&detach(next, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Unknown);
    assert_eq!(outcome.disk(), DiskAfter::Unknown);
    assert_eq!(steps(&sandbox.calls), lines(&[&UNMOUNT]));
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);
    assert!(!sandbox.hold("data").unwrap().confirmed);

    // One command has one answer: the same command again gets the answer
    // of the first time, from the record, and no call.
    let again = sandbox.detach(&detach(next, "data", 1)).await;
    assert_eq!(again, outcome);
    assert_eq!(again.disk(), DiskAfter::Unknown);
    assert_eq!(steps(&sandbox.calls), lines(&[&UNMOUNT]));

    // A node that starts again takes the slot as the record says.
    sandbox.restart(2);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);

    // The next detach takes the disk out.
    let outcome = sandbox.detach(&detach(next + 1, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test(start_paused = true)]
async fn a_failed_unmount_on_an_unconfirmed_slot_is_not_restored_as_attached() {
    failed_unmount_on_an_unconfirmed_slot(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_unmount_after_a_dropped_attach_is_not_restored_as_attached() {
    failed_unmount_on_an_unconfirmed_slot(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_detach_that_names_another_attach_of_an_unconfirmed_slot_says_unknown() {
    let (mut sandbox, next) = unconfirmed(false).await;
    let kept = sandbox.kept("data").operation;

    // The slot holds the volume under operation 1, and operation 9 is named.
    let outcome = sandbox.detach(&detach(next, "data", 9)).await;

    let disk = DiskAfter::Unknown;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER]));
    assert_eq!(sandbox.kept("data").operation, kept);
    assert!(!sandbox.hold("data").unwrap().confirmed);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);
}

#[tokio::test]
async fn a_detach_that_names_no_held_attachment_changes_nothing() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(2, "data", 1), disk).await;
    clear(&sandbox.calls);

    // The volume is held under a later attach than the one named.
    let outcome = sandbox.detach(&detach(3, "data", 1)).await;
    let disk = DiskAfter::InUse;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });

    // The volume is held in another slot than the one named.
    let other_slot = DetachVolume {
        slot: 0,
        ..detach(4, "data", 2)
    };
    let outcome = sandbox.detach(&other_slot).await;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });

    // No slot holds the volume.
    let outcome = sandbox.detach(&detach(1, "other", 1)).await;
    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert!(outcome.disk().disconnected());
    assert!(!outcome.disk().never_exposed());

    // Of the first two only the counter is kept. The last was written
    // down, the command and its answer in one write: its volume holds no
    // slot.
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &COUNTER, &COUNTER, &RECORD])
    );
    assert_eq!(sandbox.record("data").highest_counter().unwrap(), 4);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
}

#[tokio::test]
async fn a_detach_of_a_volume_that_a_detach_took_out_is_a_new_command_and_is_written() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    let detached = sandbox.detach(&detach(2, "data", 1)).await;
    assert_eq!(detached, VolumeDetachOutcome::Detached);
    assert_eq!(sandbox.hold("data"), None);
    clear(&sandbox.calls);

    // The record is there and names no hold, so nothing is kept from this
    // detach: it is written, and its answer says that no slot has the disk.
    let outcome = sandbox.detach(&detach(3, "data", 1)).await;

    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER, &RECORD]));
    assert_eq!(sandbox.written("data")["operation_id"], json!("op-3"));
    assert_eq!(sandbox.hold("data"), None);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn a_command_refused_because_the_volume_is_held_leaves_the_record_of_what_holds_it() {
    let mut sandbox = volumes(2);
    let holds = attach(1, "data", 1);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&holds, disk).await;
    let record = sandbox.written("data");
    clear(&sandbox.calls);

    // A later attach of the volume, and a detach that names another attach,
    // another slot or another path.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "data", 0), disk).await;
    let disk = DiskAfter::InUse;
    assert_eq!(outcome, VolumeAttachOutcome::VolumeAlreadyAttached { disk });
    let outcome = sandbox.detach(&detach(3, "data", 2)).await;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    let other_slot = DetachVolume {
        slot: 0,
        ..detach(4, "data", 1)
    };
    let outcome = sandbox.detach(&other_slot).await;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    let other_path = DetachVolume {
        path: "/mnt/other".to_owned(),
        ..detach(5, "data", 1)
    };
    let outcome = sandbox.detach(&other_path).await;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });

    // Nothing was done. Of each command only its counter was kept, before
    // its answer: the record still says that the first attach holds slot 1.
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&COUNTER, &COUNTER, &COUNTER, &COUNTER])
    );
    assert_eq!(sandbox.record("data").highest_counter().unwrap(), 5);
    assert_eq!(sandbox.written("data"), record);
    assert_eq!(record["steps"]["attach"]["input"]["slot"], json!(1));
    assert_eq!(
        record["steps"]["attach"]["progress"],
        json!({"finished": "attached"})
    );

    // A command from before the highest counter is refused, also the one
    // that holds the volume and each of the refused ones. The hold stays.
    clear(&sandbox.calls);
    let disk = backend(&sandbox.calls);
    let late = sandbox.try_attach(&holds, disk).await;
    assert_eq!(refusal(late), "stale");
    let late = sandbox.try_detach(&detach(3, "data", 1)).await;
    assert_eq!(refusal(late), "stale");
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.written("data"), record);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);

    // A detach of what holds the volume, under the highest counter.
    let outcome = sandbox.detach(&detach(5, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test(start_paused = true)]
async fn an_attach_interrupted_at_the_path_check_keeps_its_slot_from_a_second_volume() {
    let mut sandbox = volumes(2);
    // The guest does not answer the path check and the caller gives up. The
    // record says that the attach into slot 1 started.
    answer(&sandbox.checks, &[Answer::Hangs]);
    let (first, disk) = (attach(1, "data", 1), backend(&sandbox.calls));
    let call = sandbox.try_attach(&first, disk);
    tokio::time::timeout(Duration::from_secs(1), call)
        .await
        .unwrap_err();
    assert_eq!(
        sandbox.written("data")["steps"]["attach"]["progress"],
        json!("started")
    );
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    clear(&sandbox.calls);

    // A second volume asks for that slot. It gets no disk at a path and no
    // call on the guest, and its record holds nothing.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
    assert_eq!(steps(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.hold("other"), None);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);

    // A node that starts again takes each record: no two name one slot.
    sandbox.restart(2);
    let hold = sandbox.hold("data").unwrap();
    assert_eq!((hold.slot, hold.confirmed), (1, false));
    assert_eq!(sandbox.hold("other"), None);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Unconfirmed);

    // The detach of the first volume frees the slot for the second.
    let outcome = sandbox.detach(&detach(2, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
}

#[tokio::test]
async fn an_attach_that_no_slot_can_take_is_one_write_and_never_a_command_that_started() {
    use VolumeAttachOutcome::{NoSlots, SlotOutOfRange, SlotTaken};
    // (the sandbox's slots, the slot asked for, the answer, its written word)
    let rows = [
        (0, 0, NoSlots, "no_slots"),
        (2, 2, SlotOutOfRange, "slot_out_of_range"),
        (2, 0, SlotTaken, "slot_taken"),
    ];
    for (slots, slot, refused, name) in rows {
        let mut sandbox = volumes(slots);
        if slots > 0 {
            let held = backend(&sandbox.calls);
            sandbox.attach(&attach(1, "held", 0), held).await;
        }
        clear(&sandbox.calls);
        // A second write of the record would fail. There is none: the
        // command and its answer are one write.
        answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
        let disk = backend(&sandbox.calls);

        let outcome = sandbox.attach(&attach(2, "data", slot), disk).await;

        assert_eq!(outcome, refused, "{name}");
        assert_eq!(log(&sandbox.calls), lines(&[&COUNTER, &RECORD]), "{name}");
        let written = sandbox.written("data");
        let progress = &written["steps"]["attach"]["progress"];
        assert_eq!(*progress, json!({ "finished": name }), "{name}");
        assert_eq!(sandbox.hold("data"), None, "{name}");

        // A node that starts again takes each record, and the slot is
        // still the first volume's.
        sandbox.record_writes.lock().unwrap().clear();
        sandbox.restart(slots);
        assert_eq!(sandbox.hold("data"), None, "{name}");
        let state = sandbox.volumes.slot_state(0);
        assert_eq!(state == SlotState::Attached, slots > 0, "{name}");
    }
}

#[tokio::test]
async fn a_slot_is_free_again_only_when_an_answer_that_holds_nothing_is_written() {
    let mut sandbox = volumes(2);
    // The path holds files, and the answer that says so is not written.
    sandbox
        .not_empty
        .lock()
        .unwrap()
        .push("/mnt/data".to_owned());
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Unknown);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    // The record says that the attach started: it holds slot 1.
    let hold = sandbox.hold("data").unwrap();
    assert_eq!((hold.slot, hold.confirmed), (1, false));

    // So no other volume gets the slot: by a command or by its record.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
    let other = RecordedHold {
        volume_id: "other".to_owned(),
        ..hold
    };
    let disk = backend(&sandbox.calls);
    let refused = sandbox
        .volumes
        .restore(&other, &other.volume_id, disk)
        .unwrap_err();
    assert!(matches!(
        refused,
        RestoreError::Slot(AttachError::SlotTaken(1))
    ));

    // A detach whose answer is not written does not free it either.
    answer(&sandbox.record_writes, &[Answer::Fails]);
    let cleanup = detach(2, "data", 1);
    let refused = sandbox.try_detach(&cleanup).await;
    assert_eq!(refusal(refused), "write");
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);

    // The detach is written: one write, and no call on the guest or the
    // slot, which has no disk in it. Then the slot is free.
    clear(&sandbox.calls);
    let outcome = sandbox.detach(&cleanup).await;
    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(log(&sandbox.calls), lines(&[&RECORD]));
    assert_eq!(sandbox.hold("data"), None);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(3, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
}

// An attach of "data" to slot 1 whose answer, that the path holds files, is
// to be seen in the record and was not given: its write failed late. The
// record names no hold, and the sandbox keeps the slot.
async fn keep_slot_1_after_a_late_write(sandbox: &mut Volumes) {
    sandbox
        .not_empty
        .lock()
        .unwrap()
        .push("/mnt/data".to_owned());
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    sandbox.late_writes.store(true, Ordering::SeqCst);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    sandbox.late_writes.store(false, Ordering::SeqCst);
    assert_eq!(outcome, VolumeAttachOutcome::Unknown);
    assert_eq!(sandbox.hold("data"), None);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
}

#[tokio::test]
async fn a_detach_of_a_kept_slot_is_not_written_over_the_hold_of_another() {
    // Who attached the volume after its record showed no hold: the sandbox,
    // the slot and the attach operation. The slot is kept for "op-1" in
    // slot 1 of `SANDBOX`: the first row differs in all three, each other
    // row in one.
    let rows = [
        ("sandbox-2", 0, "op-2"),
        ("sandbox-2", 1, "op-1"),
        (SANDBOX, 0, "op-1"),
        (SANDBOX, 1, "op-2"),
    ];
    for (holder, slot, operation) in rows {
        let name = format!("{holder} slot {slot} {operation}");
        let mut first = volumes(2);
        keep_slot_1_after_a_late_write(&mut first).await;
        // The holder has the same records and its own table.
        let mut second = volumes_of(holder, 2);
        second.stores = first.stores.clone();
        let disk = backend(&second.calls);
        let held = AttachVolume {
            operation_id: operation.to_owned(),
            ..attach(2, "data", slot)
        };
        let outcome = second.attach(&held, disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Attached, "{name}");
        let hold = second.hold("data");
        assert_eq!(
            hold,
            Some(RecordedHold {
                sandbox_id: holder.to_owned(),
                volume_id: "data".to_owned(),
                slot,
                path: "/mnt/data".to_owned(),
                attach_operation_id: operation.to_owned(),
                confirmed: true,
            }),
            "{name}"
        );
        let written = second.written("data");
        clear(&first.calls);

        // The cleanup of the first attach comes under a counter above the
        // holder's.
        let outcome = first.detach(&detach(3, "data", 1)).await;

        let disk = DiskAfter::Unknown;
        assert_eq!(
            outcome,
            VolumeDetachOutcome::AttachmentNotFound { disk },
            "{name}"
        );
        assert_eq!(first.written("data"), written, "{name}");
        assert_eq!(first.hold("data"), hold, "{name}: the hold is lost");
        // The command was seen, and no more of it is written.
        assert_eq!(log(&first.calls), lines(&[&COUNTER]), "{name}");
        assert_eq!(first.record("data").highest_counter().unwrap(), 3);
        // Under a hold of its own sandbox the slot stays kept. Under the
        // hold of another sandbox it is free: the command names it, and no
        // disk is in it.
        let free = holder != SANDBOX;
        let expected = if free {
            VolumeAttachOutcome::Attached
        } else {
            VolumeAttachOutcome::SlotTaken
        };
        let disk = backend(&first.calls);
        let outcome = first.attach(&attach(2, "other", 1), disk).await;
        assert_eq!(outcome, expected, "{name}");

        // Once the holder's detach is written, the record names no hold:
        // the cleanup is written, and the slot is free.
        let cleanup = DetachVolume {
            slot,
            attach_operation_id: operation.to_owned(),
            ..detach(4, "data", 2)
        };
        let outcome = second.detach(&cleanup).await;
        assert_eq!(outcome, VolumeDetachOutcome::Detached, "{name}");
        let outcome = first.detach(&detach(5, "data", 1)).await;
        let disk = DiskAfter::Disconnected;
        assert_eq!(
            outcome,
            VolumeDetachOutcome::AttachmentNotFound { disk },
            "{name}"
        );
        if !free {
            let disk = backend(&first.calls);
            let outcome = first.attach(&attach(3, "other", 1), disk).await;
            assert_eq!(outcome, VolumeAttachOutcome::Attached, "{name}");
        }
    }
}

#[tokio::test]
async fn a_detach_frees_the_empty_slot_that_it_names_under_the_hold_of_another_sandbox() {
    let mut first = volumes(2);
    keep_slot_1_after_a_late_write(&mut first).await;
    let mut second = volumes_of("sandbox-2", 2);
    second.stores = first.stores.clone();
    let disk = backend(&second.calls);
    let outcome = second.attach(&attach(2, "data", 0), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    let hold = second.hold("data");
    let written = second.written("data");
    let disk = DiskAfter::Unknown;
    let not_found = VolumeDetachOutcome::AttachmentNotFound { disk };

    // A detach that names another attach than the one that the slot is
    // kept for frees nothing.
    let outcome = first.detach(&detach(3, "data", 9)).await;
    assert_eq!(outcome, not_found);
    let disk = backend(&first.calls);
    let outcome = first.attach(&attach(2, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);

    // The slot goes with the answer only: a detach whose counter cannot be
    // written gets none, and frees nothing.
    answer(&first.counter_writes, &[Answer::Fails]);
    let refused = first.try_detach(&detach(4, "data", 1)).await;
    assert_eq!(refusal(refused), "write");
    let disk = backend(&first.calls);
    let outcome = first.attach(&attach(3, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);

    // The detach that names the slot, its path and its attach frees it,
    // with the same answer, and the record of the other sandbox stays.
    let outcome = first.detach(&detach(4, "data", 1)).await;
    assert_eq!(outcome, not_found);
    assert_eq!(first.written("data"), written);
    assert_eq!(first.hold("data"), hold);
    assert_eq!(first.record("data").highest_counter().unwrap(), 4);
    let disk = backend(&first.calls);
    let outcome = first.attach(&attach(4, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);

    // A slot with a disk in it stays kept. The sandbox is given a record
    // that names the hold of another sandbox while its own slot serves the
    // volume: it does not give the slot up on the word of that record.
    let mut first = volumes(2);
    let disk = backend(&first.calls);
    let outcome = first.attach(&attach(1, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    let own = std::mem::replace(&mut first.stores, second.stores.clone());
    clear(&first.calls);
    let outcome = first.detach(&detach(5, "data", 1)).await;
    let disk = DiskAfter::InUse;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(steps(&first.calls), NO_CALLS);
    // The slot is still the volume's: with the sandbox's own record back,
    // the detach of its attach takes the disk out.
    first.stores = own;
    let outcome = first.detach(&detach(2, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(steps(&first.calls)[..1], UNMOUNT);
    assert_eq!(first.volumes.slot_state(1), SlotState::Empty);
}

#[tokio::test]
async fn an_attach_that_comes_again_frees_its_slot_when_its_answer_holds_nothing() {
    let mut sandbox = volumes(2);
    keep_slot_1_after_a_late_write(&mut sandbox).await;
    clear(&sandbox.calls);

    // The record gives the answer, and nothing is done or written.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::PathNotEmpty);
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    // When it comes once more, the slot is kept for another attach, and
    // stays so.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::PathNotEmpty);
    let outcome = sandbox.detach(&detach(3, "other", 2)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);

    // An attach whose answer the record does not have keeps its slot, also
    // when it comes again.
    let mut sandbox = volumes(2);
    sandbox
        .not_empty
        .lock()
        .unwrap()
        .push("/mnt/data".to_owned());
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    for _ in 0..2 {
        let disk = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Unknown);
    }
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
}

#[tokio::test]
async fn a_detach_that_comes_again_frees_its_slot_when_its_answer_holds_nothing() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    // The disk goes out of the slot, and the write of the answer fails late.
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    sandbox.late_writes.store(true, Ordering::SeqCst);
    let cleanup = detach(2, "data", 1);
    let outcome = sandbox.detach(&cleanup).await;
    sandbox.late_writes.store(false, Ordering::SeqCst);
    assert_eq!(outcome, VolumeDetachOutcome::Unknown);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
    assert_eq!(sandbox.hold("data"), None);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
    clear(&sandbox.calls);

    // The record gives the answer, and nothing is done or written.
    let outcome = sandbox.detach(&cleanup).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);

    // A detach whose answer the record does not have keeps its slot, also
    // when it comes again.
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
    for _ in 0..2 {
        let outcome = sandbox.detach(&cleanup).await;
        assert_eq!(outcome, VolumeDetachOutcome::Unknown);
    }
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
}

#[tokio::test]
async fn a_detach_of_nothing_is_one_write_and_never_a_hold_of_the_slot_that_it_names() {
    let mut sandbox = volumes(2);
    // Another volume is in the slot that the detach names.
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "other", 1), disk).await;
    clear(&sandbox.calls);
    // A second write of the record would fail. There is none.
    answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);

    let outcome = sandbox.detach(&detach(1, "data", 1)).await;

    let disk = DiskAfter::Disconnected;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(log(&sandbox.calls), lines(&[&COUNTER, &RECORD]));
    assert_eq!(
        sandbox.written("data")["steps"]["detach"]["progress"],
        json!({"finished": {"attachment_not_found": {"disk": "disconnected"}}})
    );
    assert_eq!(sandbox.hold("data"), None);

    // A node that starts again takes each record: the slot is the other
    // volume's, and its detach takes the disk out.
    sandbox.record_writes.lock().unwrap().clear();
    sandbox.restart(2);
    assert_eq!(sandbox.hold("data"), None);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
    let outcome = sandbox.detach(&detach(2, "other", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
}

#[tokio::test]
async fn a_detach_unmounts_its_own_volume_and_not_the_next_one_at_the_path() {
    let mut sandbox = volumes(2);
    let path = "/mnt/shared";
    let at_path = |volume: &str, slot: u8| AttachVolume {
        path: path.to_owned(),
        ..attach(1, volume, slot)
    };
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&at_path("data", 0), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    assert_eq!(sandbox.mounted_at(path), Some((0, "data".to_owned())));

    // The guest unmounts and the hypervisor does not answer: the slot keeps
    // the volume, and the path is free.
    answer(&sandbox.reopens, &[Answer::Fails]);
    let taken_out = DetachVolume {
        slot: 0,
        path: path.to_owned(),
        ..detach(2, "data", 1)
    };
    let outcome = sandbox.detach(&taken_out).await;
    assert_eq!(outcome, VolumeDetachOutcome::DeviceDetachFailed);
    assert_eq!(sandbox.volumes.slot_state(0), SlotState::Unconfirmed);
    assert_eq!(sandbox.mounted_at(path), None);

    // A second volume is mounted at the path.
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&at_path("other", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    assert_eq!(sandbox.mounted_at(path), Some((1, "other".to_owned())));
    clear(&sandbox.calls);

    // The detach of the first volume again names that volume and its slot
    // to the guest, and the mount of the second stays.
    let again = DetachVolume {
        operation_id: "op-3".to_owned(),
        counter: 3,
        ..taken_out
    };
    let outcome = sandbox.detach(&again).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(
        steps(&sandbox.calls)[0],
        format!("guest unmount slot=0 volume=data path={path}")
    );
    assert_eq!(sandbox.mounted_at(path), Some((1, "other".to_owned())));
    assert_eq!(sandbox.volumes.slot_state(0), SlotState::Empty);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
}

#[tokio::test]
async fn a_release_that_fails_after_the_disk_is_out_still_frees_the_volume() {
    let mut sandbox = volumes(1);
    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Release;
    sandbox.attach(&attach(1, "data", 0), disk).await;

    let taken_out = DetachVolume {
        slot: 0,
        ..detach(2, "data", 1)
    };
    let outcome = sandbox.detach(&taken_out).await;

    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(3, "data", 0), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
}

#[test]
fn only_a_disk_that_never_connected_is_known_to_be_unseen() {
    // (where the disk is, disconnected, never exposed)
    let rows = [
        (DiskAfter::NeverConnected, true, true),
        (DiskAfter::Disconnected, true, false),
        (DiskAfter::InUse, false, false),
        (DiskAfter::Unknown, false, false),
    ];
    for (disk, disconnected, never_exposed) in rows {
        assert_eq!(disk.disconnected(), disconnected, "{disk:?}");
        assert_eq!(disk.never_exposed(), never_exposed, "{disk:?}");
    }
}

#[test]
fn each_answer_is_read_back_from_its_written_form() {
    let disks = [
        DiskAfter::NeverConnected,
        DiskAfter::Disconnected,
        DiskAfter::InUse,
        DiskAfter::Unknown,
    ];
    let mut attaches = vec![
        VolumeAttachOutcome::Attached,
        VolumeAttachOutcome::NoSlots,
        VolumeAttachOutcome::SlotOutOfRange,
        VolumeAttachOutcome::SlotTaken,
        VolumeAttachOutcome::ReadOnlyDisk,
        VolumeAttachOutcome::ReadAccessUnsupported,
        VolumeAttachOutcome::PathNotEmpty,
        VolumeAttachOutcome::Unknown,
    ];
    let mut detaches = vec![
        VolumeDetachOutcome::Detached,
        VolumeDetachOutcome::UnmountFailed,
        VolumeDetachOutcome::DeviceDetachFailed,
        VolumeDetachOutcome::Unknown,
    ];
    for disk in disks {
        attaches.push(VolumeAttachOutcome::VolumeAlreadyAttached { disk });
        attaches.push(VolumeAttachOutcome::DeviceAttachFailed { disk });
        attaches.push(VolumeAttachOutcome::MountFailed { disk });
        detaches.push(VolumeDetachOutcome::AttachmentNotFound { disk });
    }
    for outcome in attaches {
        let written = serde_json::to_value(outcome).unwrap();
        let read: VolumeAttachOutcome = serde_json::from_value(written).unwrap();
        assert_eq!(read, outcome);
    }
    for outcome in detaches {
        let written = serde_json::to_value(outcome).unwrap();
        let read: VolumeDetachOutcome = serde_json::from_value(written).unwrap();
        assert_eq!(read, outcome);
    }
    // A record on disk outlives the program that wrote it: the words stay.
    let failed = VolumeAttachOutcome::MountFailed {
        disk: DiskAfter::NeverConnected,
    };
    assert_eq!(
        serde_json::to_value(failed).unwrap(),
        json!({"mount_failed": {"disk": "never_connected"}})
    );
    let not_found = VolumeDetachOutcome::AttachmentNotFound {
        disk: DiskAfter::InUse,
    };
    assert_eq!(
        serde_json::to_value(not_found).unwrap(),
        json!({"attachment_not_found": {"disk": "in_use"}})
    );
}

/// What a node did with the volume `data` before it stopped.
#[derive(Clone, Copy, Debug)]
enum Before {
    Attached,
    AttachRefused,
    MountFailedAndCleanedUp,
    MountFailedAndNotCleanedUp,
    AttachDroppedAtThePathCheck,
    AttachDroppedAtTheGuestMount,
    AttachAnswerNotWritten,
    Detached,
    DetachFailedAtTheUnmount,
    DetachFailedAtTheHypervisor,
    DetachDropped,
    DetachOfNothing,
}

/// Runs `before` on a sandbox with two slots; `data` goes into slot 1.
async fn run(sandbox: &mut Volumes, before: Before) {
    let wait = Duration::from_secs(1);
    let request = attach(1, "data", 1);
    let attaches = !matches!(before, Before::DetachOfNothing | Before::AttachRefused);
    match before {
        Before::MountFailedAndCleanedUp => answer(&sandbox.mounts, &[Answer::Fails]),
        Before::MountFailedAndNotCleanedUp => {
            answer(&sandbox.mounts, &[Answer::Fails]);
            answer(&sandbox.unmounts, &[Answer::Fails]);
        }
        Before::AttachDroppedAtThePathCheck => answer(&sandbox.checks, &[Answer::Hangs]),
        Before::AttachDroppedAtTheGuestMount => answer(&sandbox.mounts, &[Answer::Hangs]),
        Before::AttachAnswerNotWritten => {
            answer(&sandbox.record_writes, &[Answer::Fine, Answer::Fails]);
        }
        _ => {}
    }
    if attaches {
        let disk = backend(&sandbox.calls);
        let call = sandbox.try_attach(&request, disk);
        // A call that hangs is dropped; every other one answers at once.
        let _dropped = tokio::time::timeout(wait, call).await;
    }
    let taken_out = detach(2, "data", 1);
    match before {
        Before::AttachRefused => {
            let disk = backend(&sandbox.calls);
            sandbox.attach(&attach(1, "other", 1), disk).await;
            let disk = backend(&sandbox.calls);
            let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
            assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);
            // The other volume is taken out, so that only `data` is looked at.
            sandbox.detach(&detach(2, "other", 1)).await;
        }
        Before::Detached | Before::DetachOfNothing => {
            sandbox.detach(&taken_out).await;
        }
        Before::DetachFailedAtTheUnmount => {
            answer(&sandbox.unmounts, &[Answer::Fails]);
            sandbox.detach(&taken_out).await;
        }
        Before::DetachFailedAtTheHypervisor => {
            answer(&sandbox.reopens, &[Answer::Fails]);
            sandbox.detach(&taken_out).await;
        }
        Before::DetachDropped => {
            answer(&sandbox.unmounts, &[Answer::Hangs]);
            let call = sandbox.try_detach(&taken_out);
            tokio::time::timeout(wait, call).await.unwrap_err();
        }
        _ => {}
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_that_started_again_holds_what_each_record_says_and_frees_no_slot() {
    use Before::{
        AttachAnswerNotWritten, AttachDroppedAtTheGuestMount, AttachDroppedAtThePathCheck,
        AttachRefused, Attached, DetachDropped, DetachFailedAtTheHypervisor,
        DetachFailedAtTheUnmount, DetachOfNothing, Detached, MountFailedAndCleanedUp,
        MountFailedAndNotCleanedUp,
    };
    // (what the node did, slot 1 before the node stopped, slot 1 after it
    // started again)
    let rows = [
        (Attached, SlotState::Attached, SlotState::Attached),
        (AttachRefused, SlotState::Empty, SlotState::Empty),
        (MountFailedAndCleanedUp, SlotState::Empty, SlotState::Empty),
        (
            MountFailedAndNotCleanedUp,
            SlotState::Attached,
            SlotState::Unconfirmed,
        ),
        // The node cannot know that the first step never ran.
        (
            AttachDroppedAtThePathCheck,
            SlotState::Empty,
            SlotState::Unconfirmed,
        ),
        (
            AttachDroppedAtTheGuestMount,
            SlotState::Attached,
            SlotState::Unconfirmed,
        ),
        (
            AttachAnswerNotWritten,
            SlotState::Attached,
            SlotState::Unconfirmed,
        ),
        (Detached, SlotState::Empty, SlotState::Empty),
        (
            DetachFailedAtTheUnmount,
            SlotState::Attached,
            SlotState::Attached,
        ),
        (
            DetachFailedAtTheHypervisor,
            SlotState::Unconfirmed,
            SlotState::Unconfirmed,
        ),
        (DetachDropped, SlotState::Attached, SlotState::Unconfirmed),
        (DetachOfNothing, SlotState::Empty, SlotState::Empty),
    ];
    for (before, stopped, started) in rows {
        let mut sandbox = volumes(2);
        run(&mut sandbox, before).await;
        assert_eq!(sandbox.volumes.slot_state(1), stopped, "{before:?}");

        sandbox.restart(2);

        // The node asked nothing of the guest, the jail or the hypervisor.
        let held = started != SlotState::Empty;
        let prepared: &[&str] = if held { &["prepare", "pinned"] } else { &[] };
        assert_eq!(log(&sandbox.calls), lines(&[prepared]), "{before:?}");
        assert_eq!(sandbox.volumes.slot_state(1), started, "{before:?}");
        assert_eq!(
            sandbox.volumes.slot_state(0),
            SlotState::Empty,
            "{before:?}"
        );
        // A slot that was held is never free after the restart.
        assert!(held || stopped == SlotState::Empty, "{before:?}");

        clear(&sandbox.calls);
        let other = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(1, "spare", 1), other).await;
        if !held {
            assert_eq!(outcome, VolumeAttachOutcome::Attached, "{before:?}");
            continue;
        }
        // The slot and the volume are given to no other command.
        assert_eq!(outcome, VolumeAttachOutcome::SlotTaken, "{before:?}");
        let again = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(7, "data", 0), again).await;
        let disk = if started == SlotState::Attached {
            DiskAfter::InUse
        } else {
            DiskAfter::Unknown
        };
        assert_eq!(
            outcome,
            VolumeAttachOutcome::VolumeAlreadyAttached { disk },
            "{before:?}"
        );
        assert_eq!(outcome.disk(), disk, "{before:?}");
        assert_eq!(steps(&sandbox.calls), NO_CALLS, "{before:?}");

        // A save of the paused sandbox reaches the disk.
        sandbox.volumes.flush_paused().unwrap();
        assert_eq!(count(&sandbox.calls, "flush"), 1, "{before:?}");

        // Only a detach that succeeds frees the slot.
        clear(&sandbox.calls);
        let outcome = sandbox.detach(&detach(9, "data", 1)).await;
        assert_eq!(outcome, VolumeDetachOutcome::Detached, "{before:?}");
        assert_eq!(
            steps(&sandbox.calls),
            lines(&[&UNMOUNT, &PUT_BACK, &RELEASE]),
            "{before:?}"
        );
        assert_eq!(
            sandbox.volumes.slot_state(1),
            SlotState::Empty,
            "{before:?}"
        );
        sandbox.restart(2);
        assert_eq!(
            sandbox.volumes.slot_state(1),
            SlotState::Empty,
            "{before:?}"
        );
    }
}

#[tokio::test]
async fn a_command_from_before_the_restart_gets_its_written_answer_after_it() {
    let mut sandbox = volumes(2);
    let request = attach(1, "data", 1);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&request, disk).await;

    sandbox.restart(2);
    clear(&sandbox.calls);

    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&request, disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    assert_eq!(log(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
}

#[tokio::test]
async fn a_record_names_what_it_holds() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(4, "data", 1), disk).await;

    let attached = RecordedHold {
        sandbox_id: SANDBOX.to_owned(),
        volume_id: "data".to_owned(),
        slot: 1,
        path: "/mnt/data".to_owned(),
        attach_operation_id: "op-4".to_owned(),
        confirmed: true,
    };
    assert_eq!(sandbox.hold("data"), Some(attached.clone()));

    // A detach that did not unmount is a later operation. Its record names
    // the attach that holds the slot.
    answer(&sandbox.unmounts, &[Answer::Fails]);
    sandbox.detach(&detach(5, "data", 4)).await;
    assert_eq!(sandbox.hold("data"), Some(attached));

    sandbox.detach(&detach(6, "data", 4)).await;
    assert_eq!(sandbox.hold("data"), None);
}

#[tokio::test]
async fn a_record_that_the_sandbox_cannot_take_changes_nothing() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    let hold = sandbox.hold("data").unwrap();

    // The record of another sandbox.
    let mut other = volumes_of("sandbox-2", 2);
    let disk = backend(&other.calls);
    let refused = other
        .volumes
        .restore(&hold, &hold.volume_id, disk)
        .unwrap_err();
    assert!(matches!(refused, RestoreError::OtherSandbox), "{refused:?}");
    assert_eq!(other.volumes.slot_state(1), SlotState::Empty);
    assert_eq!(log(&other.calls), NO_CALLS);

    // A second record for a slot that the sandbox holds, and a slot that
    // the sandbox does not have.
    clear(&sandbox.calls);
    let second = RecordedHold {
        volume_id: "other".to_owned(),
        ..hold.clone()
    };
    let disk = backend(&sandbox.calls);
    let refused = sandbox
        .volumes
        .restore(&second, &second.volume_id, disk)
        .unwrap_err();
    assert!(
        matches!(refused, RestoreError::Slot(AttachError::SlotTaken(1))),
        "{refused:?}"
    );
    let beyond = RecordedHold { slot: 2, ..hold };
    let disk = backend(&sandbox.calls);
    let refused = sandbox
        .volumes
        .restore(&beyond, &beyond.volume_id, disk)
        .unwrap_err();
    assert!(
        matches!(refused, RestoreError::Slot(AttachError::SlotOutOfRange(2))),
        "{refused:?}"
    );
    assert_eq!(log(&sandbox.calls), NO_CALLS);

    // The volume the slot held before is the one a detach takes out.
    let outcome = sandbox.detach(&detach(2, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
}

#[tokio::test]
async fn a_disk_that_cannot_be_opened_again_is_held_and_not_confirmed() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;
    let hold = sandbox.hold("data").unwrap();
    assert!(hold.confirmed);

    let mut started = volumes(2);
    let mut disk = backend(&started.calls);
    disk.fault = BackendFault::Prepare;
    let state = started
        .volumes
        .restore(&hold, &hold.volume_id, disk)
        .unwrap();

    assert_eq!(state, SlotState::Unconfirmed);
    assert_eq!(started.volumes.slot_state(1), SlotState::Unconfirmed);
    let other = backend(&started.calls);
    started.stores = std::mem::take(&mut sandbox.stores);
    let outcome = started.attach(&attach(1, "other", 1), other).await;
    assert_eq!(outcome, VolumeAttachOutcome::SlotTaken);

    // The record still says "attached", and the sandbox that holds the
    // slot does not know that the hypervisor serves the disk. Another
    // sandbox of the node has only the record: it does not say "in use".
    let mut second = volumes_of("sandbox-2", 2);
    second.stores = std::mem::take(&mut started.stores);
    assert!(second.hold("data").unwrap().confirmed);
    let disk = backend(&second.calls);
    let outcome = second.attach(&attach(2, "data", 0), disk).await;
    let disk = DiskAfter::Unknown;
    assert_eq!(outcome, VolumeAttachOutcome::VolumeAlreadyAttached { disk });
    let outcome = second.detach(&detach(3, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(steps(&second.calls), NO_CALLS);
    assert!(second.hold("data").unwrap().confirmed);
}

#[tokio::test(start_paused = true)]
async fn a_volume_that_a_slot_of_another_sandbox_holds_takes_no_second_attach() {
    let wait = Duration::from_secs(1);
    // What the first sandbox's attach came to, and whether a second sandbox
    // of the node may then attach the volume.
    let rows: [(&str, Answer, bool); 3] = [
        ("attached", Answer::Fine, false),
        ("did not finish", Answer::Hangs, false),
        (
            "mount failed and the disk is out again",
            Answer::Fails,
            true,
        ),
    ];
    for (name, mount, free) in rows {
        let mut first = volumes(2);
        answer(&first.mounts, &[mount]);
        let disk = backend(&first.calls);
        let request = attach(1, "data", 1);
        let call = first.try_attach(&request, disk);
        let _first = tokio::time::timeout(wait, call).await;
        let written = first.written("data");
        let writes = count(&first.calls, RECORD_WRITE);

        // The second sandbox has the same records and its own table.
        let mut second = volumes_of("sandbox-2", 2);
        second.stores = std::mem::take(&mut first.stores);
        let disk = backend(&second.calls);
        let outcome = second.attach(&attach(2, "data", 0), disk).await;

        if free {
            assert_eq!(outcome, VolumeAttachOutcome::Attached, "{name}");
            continue;
        }
        // Only a slot of the sandbox that answers says "in use". The second
        // sandbox has the record alone, also of an attach with its answer.
        let disk = DiskAfter::Unknown;
        assert_eq!(
            outcome,
            VolumeAttachOutcome::VolumeAlreadyAttached { disk },
            "{name}"
        );
        assert_eq!(outcome.disk(), disk, "{name}");
        assert_eq!(log(&second.calls), NO_CALLS, "{name}");
        assert_eq!(second.volumes.slot_state(0), SlotState::Empty, "{name}");
        // The record still says what the first sandbox holds.
        assert_eq!(second.written("data"), written, "{name}");
        assert_eq!(count(&first.calls, RECORD_WRITE), writes, "{name}");
    }

    // After the detach of the first, the volume is free for the second.
    let mut first = volumes(2);
    let disk = backend(&first.calls);
    first.attach(&attach(1, "data", 1), disk).await;
    let outcome = first.detach(&detach(2, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    let mut second = volumes_of("sandbox-2", 2);
    second.stores = std::mem::take(&mut first.stores);
    let disk = backend(&second.calls);
    let outcome = second.attach(&attach(3, "data", 0), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
}

// What a detach from a sandbox that holds nothing leaves of the hold of
// another sandbox. `mount` is the answer of the guest to the first sandbox's
// mount, and `restart` says whether the node starts again before the detach.
async fn detach_from_another_sandbox(name: &str, mount: Answer, restart: bool) {
    let certain = matches!(mount, Answer::Fine);
    let mut first = volumes(2);
    answer(&first.mounts, &[mount]);
    let disk = backend(&first.calls);
    let request = attach(1, "data", 1);
    let call = first.try_attach(&request, disk);
    let _first = tokio::time::timeout(Duration::from_secs(1), call).await;
    let before = first.hold("data");
    assert_eq!(
        before
            .as_ref()
            .map(|hold| (hold.sandbox_id.as_str(), hold.slot, hold.confirmed)),
        Some((SANDBOX, 1, certain)),
        "{name}"
    );
    if restart {
        first.restart(2);
        assert_eq!(first.hold("data"), before, "{name}");
    }
    let written = first.written("data");

    // The second sandbox has the same records and its own table.
    let mut second = volumes_of("sandbox-2", 2);
    second.stores = std::mem::take(&mut first.stores);
    let detached = second.detach(&detach(2, "data", 1)).await;

    // The second sandbox has the record alone, so it does not say "in use".
    let disk = DiskAfter::Unknown;
    assert_eq!(
        detached,
        VolumeDetachOutcome::AttachmentNotFound { disk },
        "{name}"
    );
    assert!(!detached.disk().disconnected(), "{name}");
    assert!(!detached.disk().never_exposed(), "{name}");
    assert_eq!(
        second.hold("data"),
        before,
        "{name}: the record keeps the hold of the first sandbox"
    );
    assert_eq!(second.written("data"), written, "{name}");
    assert_eq!(steps(&second.calls), NO_CALLS, "{name}");
    // The command was seen: an older one is refused from now on.
    assert_eq!(second.record("data").highest_counter().unwrap(), 2);

    let other = backend(&second.calls);
    let again = second.attach(&attach(3, "data", 0), other).await;
    assert_eq!(
        again,
        VolumeAttachOutcome::VolumeAlreadyAttached { disk },
        "{name}"
    );
    assert_eq!(steps(&second.calls), NO_CALLS, "{name}");
    assert_eq!(second.volumes.slot_state(0), SlotState::Empty, "{name}");
    assert_eq!(second.hold("data"), before, "{name}");
}

#[tokio::test]
async fn a_detach_from_a_sandbox_that_holds_nothing_keeps_the_hold_of_another_sandbox() {
    detach_from_another_sandbox("attached", Answer::Fine, false).await;
}

#[tokio::test]
async fn a_detach_from_another_sandbox_after_a_node_start_keeps_the_hold() {
    detach_from_another_sandbox("attached, node started again", Answer::Fine, true).await;
}

#[tokio::test(start_paused = true)]
async fn a_detach_from_another_sandbox_keeps_a_hold_that_is_not_certain() {
    detach_from_another_sandbox("did not finish", Answer::Hangs, false).await;
}

#[tokio::test]
async fn a_detach_before_the_sandbox_took_its_holds_again_keeps_the_record() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    let before = sandbox.hold("data");
    let written = sandbox.written("data");

    // The node started again and did not yet take what the record holds.
    let mut started = volumes(2);
    started.stores = std::mem::take(&mut sandbox.stores);
    let outcome = started.detach(&detach(2, "data", 1)).await;
    let disk = DiskAfter::Unknown;
    assert_eq!(outcome, VolumeDetachOutcome::AttachmentNotFound { disk });
    assert_eq!(steps(&started.calls), NO_CALLS);
    assert_eq!(started.written("data"), written);
    assert_eq!(started.hold("data"), before);
    assert_eq!(started.record("data").highest_counter().unwrap(), 2);

    // With the hold taken, a detach takes the disk out.
    let hold = before.unwrap();
    let disk = backend(&started.calls);
    started
        .volumes
        .restore(&hold, &hold.volume_id, disk)
        .unwrap();
    let outcome = started.detach(&detach(3, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(started.hold("data"), None);
}

#[tokio::test]
async fn a_volume_in_a_slot_of_the_sandbox_takes_no_second_attach_when_its_record_is_lost() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
    assert_eq!(outcome, VolumeAttachOutcome::Attached);

    // The record is gone and says nothing. The sandbox still has the disk
    // in slot 1.
    sandbox.stores.clear();
    clear(&sandbox.calls);
    let disk = backend(&sandbox.calls);
    let outcome = sandbox.attach(&attach(2, "data", 0), disk).await;
    let disk = DiskAfter::InUse;
    assert_eq!(outcome, VolumeAttachOutcome::VolumeAlreadyAttached { disk });
    assert_eq!(steps(&sandbox.calls), NO_CALLS);
    assert_eq!(sandbox.volumes.slot_state(0), SlotState::Empty);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Attached);
}

#[tokio::test]
async fn an_attach_from_before_a_detach_is_refused_and_attaches_nothing() {
    let other_id = AttachVolume {
        operation_id: "op-9".to_owned(),
        ..attach(6, "data", 1)
    };
    // The detach of what operation 5 attached: as the second command of
    // that operation, and as an operation of its own. Then each attach whose
    // counter is not above the detach's, with the record's refusal.
    let rows: [(&str, DetachVolume, AttachVolume, &str); 5] = [
        (
            "the attach that the detach undid",
            detach(5, "data", 5),
            attach(5, "data", 1),
            "reused",
        ),
        (
            "its ID and counter into another slot",
            detach(5, "data", 5),
            attach(5, "data", 0),
            "reused",
        ),
        (
            "the attach, after a detach with a higher counter",
            detach(6, "data", 5),
            attach(5, "data", 1),
            "stale",
        ),
        (
            "the ID and counter of the detach",
            detach(6, "data", 5),
            attach(6, "data", 1),
            "reused",
        ),
        (
            "the counter of the detach under another ID",
            detach(6, "data", 5),
            other_id,
            "reused",
        ),
    ];
    for (name, detached, late, refused) in rows {
        let mut sandbox = volumes(2);
        let disk = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(5, "data", 1), disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Attached, "{name}");
        let outcome = sandbox.detach(&detached).await;
        assert_eq!(outcome, VolumeDetachOutcome::Detached, "{name}");
        let written = sandbox.written("data");
        clear(&sandbox.calls);

        let disk = backend(&sandbox.calls);
        let answer = sandbox.try_attach(&late, disk).await;

        // Never an answer that the volume is attached, with no disk in a
        // slot.
        assert_eq!(refusal(answer), refused, "{name}");
        assert_eq!(log(&sandbox.calls), NO_CALLS, "{name}");
        assert_eq!(sandbox.volumes.slot_state(0), SlotState::Empty, "{name}");
        assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty, "{name}");
        assert_eq!(sandbox.written("data"), written, "{name}");

        // An attach with a counter above the detach's is a new operation.
        let disk = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(7, "data", 1), disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Attached, "{name}");
    }
}

/// One attach as the node runs it: the volume's lock first, then the
/// command, and the lock ends when the answer is written.
async fn locked_attach(
    volumes: &mut SandboxVolumes<FakeHost, FakeHypervisor, FakeGuest>,
    directory: &Path,
    request: &AttachVolume,
    disk: Box<FakeBackend>,
) -> VolumeAttachOutcome {
    let store = RecordFile::lock_async(directory).await.unwrap();
    let mut record = OperationRecord::new(store);
    volumes
        .attach_volume(request, &request.volume_id, disk, &mut record)
        .await
        .unwrap()
}

#[tokio::test]
async fn two_commands_at_once_for_one_volume_take_turns_and_one_slot_holds_it() {
    let short = Duration::from_millis(200);
    let volume = tempfile::tempdir().unwrap();
    let mut first = volumes(2);
    let mut second = volumes_of("sandbox-2", 2);
    let (to_first, to_second) = (attach(1, "data", 1), attach(2, "data", 0));

    // The first command is at work: its guest does not answer the mount.
    first.parked.store(true, Ordering::SeqCst);
    let disk = backend(&first.calls);
    let mut one = Box::pin(locked_attach(
        &mut first.volumes,
        volume.path(),
        &to_first,
        disk,
    ));
    tokio::time::timeout(short, &mut one).await.unwrap_err();
    assert_eq!(count(&first.calls, "guest mount"), 1);

    // The second command, for the same volume into another sandbox, waits.
    // It has called nothing.
    let disk = backend(&second.calls);
    let mut two = Box::pin(locked_attach(
        &mut second.volumes,
        volume.path(),
        &to_second,
        disk,
    ));
    tokio::time::timeout(short, &mut two).await.unwrap_err();
    assert_eq!(log(&second.calls), NO_CALLS);

    // The first ends, and the second then sees all of it.
    first.parked.store(false, Ordering::SeqCst);
    assert_eq!(one.await, VolumeAttachOutcome::Attached);
    let disk = DiskAfter::Unknown;
    assert_eq!(
        two.await,
        VolumeAttachOutcome::VolumeAlreadyAttached { disk }
    );

    assert_eq!(log(&second.calls), NO_CALLS);
    assert_eq!(first.volumes.slot_state(1), SlotState::Attached);
    assert_eq!(second.volumes.slot_state(0), SlotState::Empty);
    let record = OperationRecord::new(RecordFile::lock(volume.path()).unwrap());
    let recorded = record.recorded().unwrap().unwrap();
    assert_eq!(recorded.operation_id, "op-1");
    let hold = recorded_hold(&recorded).unwrap().unwrap();
    assert_eq!((hold.sandbox_id.as_str(), hold.slot), (SANDBOX, 1));
    assert!(hold.confirmed);
}

/// What one sandbox of a race came to.
struct Raced {
    answer: Result<VolumeAttachOutcome, RecordError>,
    slot: SlotState,
    calls: Vec<String>,
}

/// One sandbox of the node, on a thread of its own. When `start` opens, it
/// attaches the volume whose directory is `directory`.
fn raced_attach(
    sandbox_id: &str,
    directory: &Path,
    request: &AttachVolume,
    start: &std::sync::Barrier,
) -> Raced {
    let mut sandbox = volumes_of(sandbox_id, 2);
    let disk = backend(&sandbox.calls);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    start.wait();
    let answer = runtime.block_on(async {
        let store = RecordFile::lock_async(directory).await.unwrap();
        let mut record = OperationRecord::new(store);
        sandbox
            .volumes
            .attach_volume(request, &request.volume_id, disk, &mut record)
            .await
    });
    Raced {
        answer,
        slot: sandbox.volumes.slot_state(request.slot),
        calls: log(&sandbox.calls),
    }
}

#[test]
fn two_sandboxes_that_race_for_one_volume_end_with_one_holder_each_time() {
    let (to_first, to_second) = (attach(1, "data", 1), attach(2, "data", 0));
    for trial in 0..100 {
        let volume = tempfile::tempdir().unwrap();
        let start = std::sync::Barrier::new(2);
        let (first, second) = std::thread::scope(|scope| {
            let one = scope.spawn(|| raced_attach(SANDBOX, volume.path(), &to_first, &start));
            let two = scope.spawn(|| raced_attach("sandbox-2", volume.path(), &to_second, &start));
            (one.join().unwrap(), two.join().unwrap())
        });

        // Which of the two holds the volume is open. One does.
        let first_holds = matches!(first.answer, Ok(VolumeAttachOutcome::Attached));
        let (holder, other, held) = if first_holds {
            (first, second, (SANDBOX, 1, "op-1"))
        } else {
            (second, first, ("sandbox-2", 0, "op-2"))
        };
        assert!(
            matches!(holder.answer, Ok(VolumeAttachOutcome::Attached)),
            "trial {trial}: {:?}",
            holder.answer
        );
        assert_eq!(holder.slot, SlotState::Attached, "trial {trial}");

        // The other is refused, because the volume is held or because its
        // counter is the older one, and it called nothing.
        assert!(
            matches!(
                other.answer,
                Ok(VolumeAttachOutcome::VolumeAlreadyAttached {
                    disk: DiskAfter::Unknown
                }) | Err(RecordError::Stale { .. })
            ),
            "trial {trial}: {:?}",
            other.answer
        );
        assert_eq!(other.slot, SlotState::Empty, "trial {trial}");
        assert_eq!(other.calls, NO_CALLS, "trial {trial}");

        // The record names the one that holds the volume.
        let record = OperationRecord::new(RecordFile::lock(volume.path()).unwrap());
        let recorded = record.recorded().unwrap().unwrap();
        assert_eq!(recorded.operation_id, held.2, "trial {trial}");
        let hold = recorded_hold(&recorded).unwrap().unwrap();
        assert_eq!(
            (hold.sandbox_id.as_str(), hold.slot),
            (held.0, held.1),
            "trial {trial}"
        );
        assert!(hold.confirmed, "trial {trial}");
    }
}

/// What the record keeps of `attach(_, "data", 1)`.
fn attach_input() -> AttachInput {
    AttachInput {
        sandbox_id: SANDBOX.to_owned(),
        volume_id: "data".to_owned(),
        slot: 1,
        access: RecordedAccess::Write,
        path: "/mnt/data".to_owned(),
        subpath: None,
        filesystem_uuid: UUID.to_owned(),
    }
}

#[tokio::test]
async fn the_record_keeps_each_command_as_its_named_input_with_the_slot() {
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    sandbox.attach(&attach(1, "data", 1), disk).await;

    // What the node wrote reads back as the type that names the slot.
    let attached = sandbox.record("data").recorded().unwrap().unwrap();
    let input = AttachInput::deserialize(&attached.steps["attach"].input).unwrap();
    assert_eq!(input, attach_input());

    // A detach that fails is the volume's latest operation. Its input names
    // the slot, the path and the attach that holds them.
    answer(&sandbox.unmounts, &[Answer::Fails]);
    sandbox.detach(&detach(2, "data", 1)).await;
    let detaching = sandbox.record("data").recorded().unwrap().unwrap();
    let input = DetachInput::deserialize(&detaching.steps["detach"].input).unwrap();
    let detach_input = DetachInput {
        sandbox_id: SANDBOX.to_owned(),
        volume_id: "data".to_owned(),
        slot: 1,
        path: "/mnt/data".to_owned(),
        attach_operation_id: "op-1".to_owned(),
    };
    assert_eq!(input, detach_input);

    // The slot of the hold is the slot of that type, for each kind of
    // command: another slot in the record is another slot held.
    for (step, record, moved) in [
        (
            "attach",
            &attached,
            serde_json::to_value(AttachInput {
                slot: 0,
                ..attach_input()
            }),
        ),
        (
            "detach",
            &detaching,
            serde_json::to_value(DetachInput {
                slot: 0,
                ..detach_input.clone()
            }),
        ),
    ] {
        assert_eq!(recorded_hold(record).unwrap().unwrap().slot, 1, "{step}");
        let mut record = record.clone();
        if let Some(command) = record.steps.get_mut(step) {
            command.input = moved.unwrap();
        }
        assert_eq!(recorded_hold(&record).unwrap().unwrap().slot, 0, "{step}");
    }

    // An input that does not read as its type is an error, not "nothing
    // held": a slot that is no number, and an attach with no access.
    let mut no_number = detaching.clone();
    if let Some(command) = no_number.steps.get_mut("detach") {
        command.input["slot"] = json!("one");
    }
    let refused = recorded_hold(&no_number).unwrap_err();
    assert_eq!(refusal::<()>(Err(refused)), "other");
    let mut no_access = attached.clone();
    if let Some(command) = no_access.steps.get_mut("attach") {
        command.input.as_object_mut().unwrap().remove("access");
    }
    let refused = recorded_hold(&no_access).unwrap_err();
    assert_eq!(refusal::<()>(Err(refused)), "other");
}

#[test]
fn a_record_whose_words_are_not_known_holds_nothing_and_says_so() {
    use crate::volume_slot::record::{Recorded, RecordedStep};
    let input = serde_json::to_value(attach_input()).unwrap();
    let recorded = |step: &str, input: &Value, outcome: Option<Value>| Recorded {
        counter: 1,
        operation_id: "op-1".to_owned(),
        steps: BTreeMap::from([(
            step.to_owned(),
            RecordedStep {
                input: input.clone(),
                outcome,
            },
        )]),
    };

    // An answer that this program does not know.
    let unknown_word = recorded("attach", &input, Some(json!("moved")));
    let refused = recorded_hold(&unknown_word).unwrap_err();
    assert_eq!(refusal::<()>(Err(refused)), "other");
    // A command that holds a slot and does not name it.
    let no_slot = recorded("attach", &json!({"volume_id": "data"}), None);
    let refused = recorded_hold(&no_slot).unwrap_err();
    assert_eq!(refusal::<()>(Err(refused)), "other");

    // A command of another kind holds nothing.
    let other_kind = recorded("make_file_system", &input, None);
    assert_eq!(recorded_hold(&other_kind).unwrap(), None);
    // An attach with no answer holds its slot, not confirmed.
    let started = recorded("attach", &input, None);
    let hold = recorded_hold(&started).unwrap().unwrap();
    assert!(!hold.confirmed);
    assert_eq!(hold.attach_operation_id, "op-1");
}

#[tokio::test]
async fn an_attach_under_the_id_of_the_detach_that_the_record_holds_is_refused_at_every_counter() {
    // The detach: the cleanup under the ID of its attach, or an operation
    // of its own.
    for detach_id in ["op-1", "op-2"] {
        let mut sandbox = volumes(2);
        let disk = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(1, "data", 1), disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Attached);
        let taken_out = DetachVolume {
            operation_id: detach_id.to_owned(),
            ..detach(2, "data", 1)
        };
        let outcome = sandbox.detach(&taken_out).await;
        assert_eq!(outcome, VolumeDetachOutcome::Detached);
        let kept = sandbox.kept("data");
        clear(&sandbox.calls);

        // Above the counter of the detach, at it and below it.
        for (counter, refused) in [(3, "reused"), (2, "reused"), (1, "stale")] {
            let name = format!("{detach_id} counter {counter}");
            let again = AttachVolume {
                operation_id: detach_id.to_owned(),
                counter,
                ..attach(1, "data", 1)
            };
            let disk = backend(&sandbox.calls);
            let answer = sandbox.try_attach(&again, disk).await;
            assert_eq!(refusal(answer), refused, "{name}");
            // Nothing is done and nothing is written, the counter too.
            assert_eq!(log(&sandbox.calls), NO_CALLS, "{name}");
            assert_eq!(sandbox.kept("data"), kept, "{name}");
            assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);
            assert_eq!(sandbox.mounted_at("/mnt/data"), None, "{name}");
        }

        // No refusal kept a counter or the slot: the detach again gets its
        // answer, and another volume takes the slot.
        let outcome = sandbox.detach(&taken_out).await;
        assert_eq!(outcome, VolumeDetachOutcome::Detached, "{detach_id}");
        assert_eq!(log(&sandbox.calls), NO_CALLS, "{detach_id}");
        let disk = backend(&sandbox.calls);
        let outcome = sandbox.attach(&attach(1, "other", 1), disk).await;
        assert_eq!(outcome, VolumeAttachOutcome::Attached, "{detach_id}");
    }
}

#[tokio::test]
async fn a_fresh_cleanup_of_a_predecessor_leaves_a_successor_under_the_same_attach_id() {
    let mut sandbox = volumes(2);
    // The predecessor: attach op-1 under counter 1, then its cleanup under
    // the same operation ID and counter 2, which releases the hold.
    let first = attach(1, "data", 1);
    let disk = backend(&sandbox.calls);
    let a1 = sandbox.try_attach(&first, disk).await;
    eprintln!("A1 attach op-1 c1: {a1:?}");
    assert_eq!(a1.unwrap(), VolumeAttachOutcome::Attached);
    let first_cleanup = DetachVolume {
        operation_id: first.operation_id.clone(),
        ..detach(2, "data", 1)
    };
    let c1 = sandbox.try_detach(&first_cleanup).await;
    eprintln!("C1 cleanup op-1 c2: {c1:?}");
    assert_eq!(c1.unwrap(), VolumeDetachOutcome::Detached);
    assert_eq!(sandbox.hold("data"), None);
    assert_eq!(sandbox.volumes.slot_state(1), SlotState::Empty);

    // The successor: the same attach operation ID, a higher counter, the
    // same volume, slot and path.
    let second = AttachVolume {
        counter: 3,
        ..first.clone()
    };
    let disk = backend(&sandbox.calls);
    let a2 = sandbox.try_attach(&second, disk).await;
    eprintln!("A2 attach op-1 c3: {a2:?}");
    if let Err(error) = &a2 {
        // The reuse is refused by design: the claim does not reproduce.
        assert!(
            matches!(error, RecordError::Reused | RecordError::Stale { .. }),
            "{error}"
        );
        assert_eq!(sandbox.mounted_at("/mnt/data"), None);
        return;
    }
    assert_eq!(a2.unwrap(), VolumeAttachOutcome::Attached);
    let successor = RecordedHold {
        sandbox_id: SANDBOX.to_owned(),
        volume_id: "data".to_owned(),
        slot: 1,
        path: "/mnt/data".to_owned(),
        attach_operation_id: "op-1".to_owned(),
        confirmed: true,
    };
    assert_eq!(sandbox.hold("data"), Some(successor.clone()));
    assert_eq!(
        sandbox.mounted_at("/mnt/data"),
        Some((1, "data".to_owned()))
    );

    // Side check: the exact stale retry of the predecessor's cleanup.
    let retry = sandbox.try_detach(&first_cleanup).await;
    eprintln!("C1-retry cleanup op-1 c2: {retry:?}");
    assert_eq!(refusal(retry), "stale");
    clear(&sandbox.calls);

    // A fresh cleanup for the predecessor: its operation ID, a counter above
    // the successor's, the same slot and path, naming attach op-1.
    let fresh_cleanup = DetachVolume {
        operation_id: first.operation_id.clone(),
        ..detach(4, "data", 1)
    };
    let c2 = sandbox.try_detach(&fresh_cleanup).await;
    eprintln!("C2 fresh cleanup op-1 c4: {c2:?}");

    let after = (
        sandbox.mounted_at("/mnt/data"),
        sandbox.volumes.slot_state(1),
        sandbox.hold("data"),
        steps(&sandbox.calls),
    );
    eprintln!("after C2: {after:?}");
    assert_eq!(
        after,
        (
            Some((1, "data".to_owned())),
            SlotState::Attached,
            Some(successor),
            NO_CALLS,
        ),
        "the predecessor's fresh cleanup (answer {c2:?}) changed the successor"
    );
}

#[tokio::test]
async fn the_name_given_with_a_disk_is_the_name_the_jail_side_gets() {
    // The name is not the volume's ID: the caller that made the disk says
    // where it lies.
    let mut sandbox = volumes(2);
    let disk = backend(&sandbox.calls);
    let mut record = sandbox.record("data");
    let outcome = sandbox
        .volumes
        .attach_volume(&attach(1, "data", 1), "directory-9", disk, &mut record)
        .await
        .unwrap();
    assert_eq!(outcome, VolumeAttachOutcome::Attached);
    let names =
        |named: Vec<Named>| -> Vec<String> { named.into_iter().map(|(_, name, _)| name).collect() };
    assert_eq!(names(bind_names(&sandbox.calls)), ["directory-9"]);
    let hold = sandbox.hold("data").unwrap();

    // A node that started again is told the name with the disk again.
    let mut started = volumes(2);
    started.stores = std::mem::take(&mut sandbox.stores);
    let disk = backend(&started.calls);
    started.volumes.restore(&hold, "directory-9", disk).unwrap();
    let outcome = started.detach(&detach(2, "data", 1)).await;
    assert_eq!(outcome, VolumeDetachOutcome::Detached);
    assert_eq!(names(unbind_names(&started.calls)), ["directory-9"]);
    assert_eq!(names(bind_names(&started.calls)), Vec::<String>::new());
}
