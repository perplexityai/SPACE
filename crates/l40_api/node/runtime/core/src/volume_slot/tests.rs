use std::collections::VecDeque;
use std::fs::File;
use std::os::fd::AsFd as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_byte_size::DiskSize;

use super::*;

mod volumes;

/// What a bind or an unbind named: the slot's path, the name of the disk's
/// directory and the file.
type Named = (String, String, Option<DiskFile>);

/// Every call the fakes got, in order, the file each bind was given, and
/// what each bind and each unbind named.
#[derive(Default)]
struct Calls {
    log: Vec<String>,
    bound: Vec<(u64, u64)>,
    bind_names: Vec<Named>,
    unbind_names: Vec<Named>,
}

type Shared = Arc<Mutex<Calls>>;

fn log(calls: &Shared) -> Vec<String> {
    calls.lock().unwrap().log.clone()
}

fn count(calls: &Shared, call: &str) -> usize {
    log(calls)
        .iter()
        .filter(|line| line.starts_with(call))
        .count()
}

fn clear(calls: &Shared) {
    calls.lock().unwrap().log.clear();
}

fn note(calls: &Shared, line: String) {
    calls.lock().unwrap().log.push(line);
}

fn identity(file: &File) -> (u64, u64) {
    let found = file.metadata().unwrap();
    (found.dev(), found.ino())
}

/// The name each test gives with a disk, where the name is not the point.
const DATA: &str = "data";

/// Which file `file` is now, read by the test itself.
fn file_of(file: &File) -> DiskFile {
    let found = file.metadata().unwrap();
    DiskFile {
        device: found.dev(),
        inode: found.ino(),
        size: found.len(),
    }
}

fn named(jail_path: &str, name: &str, file: Option<DiskFile>) -> Named {
    (jail_path.to_owned(), name.to_owned(), file)
}

fn bind_named(calls: &Shared, named: Named) {
    calls.lock().unwrap().bind_names.push(named);
}

fn unbind_named(calls: &Shared, named: Named) {
    calls.lock().unwrap().unbind_names.push(named);
}

fn bind_names(calls: &Shared) -> Vec<Named> {
    calls.lock().unwrap().bind_names.clone()
}

fn unbind_names(calls: &Shared) -> Vec<Named> {
    calls.lock().unwrap().unbind_names.clone()
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum BackendFault {
    None,
    Prepare,
    Pinned,
    Flush,
    Release,
}

struct FakeBackend {
    calls: Shared,
    disk: File,
    size: DiskSize,
    read_only: bool,
    fault: BackendFault,
    pinned: bool,
}

/// A backend over a file of its own, so that a test can tell which disk a
/// bind was given.
fn backend(calls: &Shared) -> Box<FakeBackend> {
    Box::new(FakeBackend {
        calls: calls.clone(),
        disk: tempfile::tempfile().unwrap(),
        size: DiskSize::mib(16).unwrap(),
        read_only: false,
        fault: BackendFault::None,
        pinned: false,
    })
}

impl FakeBackend {
    fn note(&self, call: &str) {
        note(&self.calls, call.to_owned());
    }
}

impl DriveBackend for FakeBackend {
    fn prepare(&mut self) -> Result<Attachment, DriveError> {
        self.note("prepare");
        if self.fault == BackendFault::Prepare {
            return Err(DriveError::Missing);
        }
        self.pinned = true;
        Attachment::new(PathBuf::from("/volumes/disk"), self.size, self.read_only, 0)
    }

    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError> {
        self.note("pinned");
        if self.fault == BackendFault::Pinned {
            return Err(DriveError::Unavailable);
        }
        if self.pinned {
            Ok(self.disk.as_fd())
        } else {
            Err(DriveError::NotPrepared)
        }
    }

    fn check(&self) -> Result<(), DriveError> {
        self.note("check");
        Ok(())
    }

    fn flush(&mut self) -> Result<(), DriveError> {
        self.note("flush");
        if self.fault == BackendFault::Flush {
            return Err(DriveError::Unavailable);
        }
        Ok(())
    }

    fn release(&mut self) -> Result<(), DriveError> {
        self.note("release");
        self.pinned = false;
        if self.fault == BackendFault::Release {
            return Err(DriveError::Unavailable);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Answer {
    Fine,
    Fails,
    /// The call never answers.
    Hangs,
}

/// The answers to the next calls of one kind. A call with no answer left
/// succeeds.
type Answers = Arc<Mutex<VecDeque<Answer>>>;

fn next(answers: &Answers) -> Answer {
    answers.lock().unwrap().pop_front().unwrap_or(Answer::Fine)
}

fn answer(answers: &Answers, next: &[Answer]) {
    answers.lock().unwrap().extend(next);
}

fn bound(calls: &Shared, file: &File) {
    calls.lock().unwrap().bound.push(identity(file));
}

#[derive(Default)]
struct FakeHost {
    calls: Shared,
    binds: Answers,
    unbinds: Answers,
}

impl SlotHost for FakeHost {
    fn bind(
        &mut self,
        jail_path: &str,
        name: &str,
        file: DiskFile,
        disk: BorrowedFd<'_>,
    ) -> io::Result<()> {
        note(&self.calls, format!("bind {jail_path}"));
        bound(&self.calls, &File::from(disk.try_clone_to_owned()?));
        bind_named(&self.calls, named(jail_path, name, Some(file)));
        if next(&self.binds) == Answer::Fails {
            return Err(io::Error::other("bind"));
        }
        Ok(())
    }

    fn unbind(&mut self, jail_path: &str, name: &str, file: Option<DiskFile>) -> io::Result<()> {
        note(&self.calls, format!("unbind {jail_path}"));
        unbind_named(&self.calls, named(jail_path, name, file));
        if next(&self.unbinds) == Answer::Fails {
            return Err(io::Error::other("unbind"));
        }
        Ok(())
    }
}

#[derive(Default)]
struct FakeHypervisor {
    calls: Shared,
    reopens: Answers,
}

impl SlotHypervisor for FakeHypervisor {
    async fn reopen_drive(&self, names: &SlotNames) -> Result<(), FcApiError> {
        note(
            &self.calls,
            format!("reopen {} {}", names.drive_id, names.jail_path),
        );
        match next(&self.reopens) {
            Answer::Fine => Ok(()),
            Answer::Fails => Err(FcApiError::RequestBodyNotObject),
            Answer::Hangs => std::future::pending().await,
        }
    }
}

struct Fixture {
    calls: Shared,
    binds: Answers,
    unbinds: Answers,
    reopens: Answers,
    slots: VolumeSlots<FakeHost, FakeHypervisor>,
}

/// A sandbox with `count` empty slots.
fn sandbox(count: u8) -> Fixture {
    let calls = Shared::default();
    let host = FakeHost {
        calls: calls.clone(),
        ..FakeHost::default()
    };
    let hypervisor = FakeHypervisor {
        calls: calls.clone(),
        ..FakeHypervisor::default()
    };
    Fixture {
        calls,
        binds: host.binds.clone(),
        unbinds: host.unbinds.clone(),
        reopens: hypervisor.reopens.clone(),
        slots: VolumeSlots::new(count, host, hypervisor),
    }
}

const ATTACH: [&str; 4] = [
    "prepare",
    "pinned",
    "bind /slot_1.img",
    "reopen slot_1 /slot_1.img",
];
const PUT_BACK: [&str; 2] = ["unbind /slot_1.img", "reopen slot_1 /slot_1.img"];

fn lines(parts: &[&[&str]]) -> Vec<String> {
    parts
        .concat()
        .iter()
        .map(|line| (*line).to_owned())
        .collect()
}

#[test]
fn a_slot_has_the_names_the_launch_gives_it() {
    let first = slot_names(0);
    assert_eq!(first.drive_id, "slot_0");
    assert_eq!(first.jail_path, "/slot_0.img");
    let last = slot_names(7);
    assert_eq!(last.drive_id, "slot_7");
    assert_eq!(last.jail_path, "/slot_7.img");
}

#[tokio::test]
async fn attach_binds_the_pinned_disk_and_then_reopens_the_drive() {
    let mut sandbox = sandbox(2);
    let disk = backend(&sandbox.calls);
    let pinned = identity(&disk.disk);

    let attachment = sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();

    assert_eq!(attachment.size(), DiskSize::mib(16).unwrap());
    assert_eq!(log(&sandbox.calls), lines(&[&ATTACH]));
    assert_eq!(sandbox.calls.lock().unwrap().bound, vec![pinned]);
    assert_eq!(sandbox.slots.state(1), SlotState::Attached);
    assert_eq!(sandbox.slots.state(0), SlotState::Empty);
}

#[tokio::test]
async fn a_sandbox_holds_a_disk_in_each_slot() {
    let mut sandbox = sandbox(2);
    for slot in [0, 1] {
        let disk = backend(&sandbox.calls);
        sandbox
            .slots
            .attach(slot, DiskAccess::Write, DATA, disk)
            .await
            .unwrap();
    }
    assert_eq!(sandbox.slots.state(0), SlotState::Attached);
    assert_eq!(sandbox.slots.state(1), SlotState::Attached);
    assert_eq!(count(&sandbox.calls, "bind"), 2);
    let bound = sandbox.calls.lock().unwrap().bound.clone();
    assert_ne!(bound[0], bound[1]);
}

/// (name, slots of the sandbox, slot, access, read-only disk, calls)
type RefusalRow = (
    &'static str,
    u8,
    u8,
    DiskAccess,
    bool,
    &'static [&'static str],
);

#[tokio::test]
async fn each_refusal_releases_the_backend_and_touches_no_slot() {
    let rows: [RefusalRow; 5] = [
        ("no slots", 0, 0, DiskAccess::Write, false, &["release"]),
        ("no such slot", 2, 2, DiskAccess::Write, false, &["release"]),
        ("slot taken", 2, 0, DiskAccess::Write, false, &["release"]),
        (
            "read-only disk",
            2,
            1,
            DiskAccess::Write,
            true,
            &["prepare", "release"],
        ),
        (
            "read access",
            2,
            1,
            DiskAccess::Read,
            true,
            &["prepare", "release"],
        ),
    ];
    for (name, slots, slot, access, read_only, calls) in rows {
        let mut sandbox = sandbox(slots);
        if slots > 0 {
            let held = backend(&sandbox.calls);
            sandbox
                .slots
                .attach(0, DiskAccess::Write, DATA, held)
                .await
                .unwrap();
        }
        clear(&sandbox.calls);
        let mut disk = backend(&sandbox.calls);
        disk.read_only = read_only;

        let error = sandbox
            .slots
            .attach(slot, access, DATA, disk)
            .await
            .unwrap_err();

        let named = match name {
            "no slots" => matches!(error, AttachError::NoSlots),
            "no such slot" => matches!(error, AttachError::SlotOutOfRange(2)),
            "slot taken" => matches!(error, AttachError::SlotTaken(0)),
            "read-only disk" => matches!(error, AttachError::ReadOnlyDisk),
            _ => matches!(error, AttachError::ReadAccessUnsupported),
        };
        assert!(named, "{name}: {error:?}");
        assert!(error.slot_unchanged(), "{name}");
        assert_eq!(log(&sandbox.calls), lines(&[calls]), "{name}");
        let held = if slots > 0 {
            SlotState::Attached
        } else {
            SlotState::Empty
        };
        assert_eq!(sandbox.slots.state(0), held, "{name}");
        assert_eq!(sandbox.slots.state(1), SlotState::Empty, "{name}");
    }
}

#[tokio::test]
async fn read_access_is_refused_on_a_writable_disk_too() {
    let mut sandbox = sandbox(1);
    let disk = backend(&sandbox.calls);

    let error = sandbox
        .slots
        .attach(0, DiskAccess::Read, DATA, disk)
        .await
        .unwrap_err();

    assert!(matches!(error, AttachError::ReadAccessUnsupported));
    assert_eq!(log(&sandbox.calls), lines(&[&["prepare", "release"]]));
}

#[tokio::test]
async fn each_failed_step_leaves_the_placeholder_and_releases_the_backend() {
    // A disk that cannot be prepared is never bound.
    let mut sandbox = sandbox(2);
    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Prepare;
    let error = sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap_err();
    assert!(matches!(error, AttachError::Backend(DriveError::Missing)));
    assert_eq!(log(&sandbox.calls), lines(&[&["prepare", "release"]]));

    // A bind that fails is not followed by a hypervisor call.
    clear(&sandbox.calls);
    answer(&sandbox.binds, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let error = sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap_err();
    assert!(matches!(error, AttachError::Bind(_)));
    assert_eq!(log(&sandbox.calls), lines(&[&ATTACH[..3], &["release"]]));

    // A hypervisor that does not open the disk gets the placeholder back.
    clear(&sandbox.calls);
    answer(&sandbox.reopens, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);
    let error = sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap_err();
    assert!(matches!(error, AttachError::Reopen(_)));
    assert!(error.slot_unchanged());
    assert_eq!(
        log(&sandbox.calls),
        lines(&[&ATTACH, &PUT_BACK, &["release"]])
    );

    // After each of the three the slot is empty and takes a disk.
    assert_eq!(sandbox.slots.state(1), SlotState::Empty);
    let disk = backend(&sandbox.calls);
    sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();
    assert_eq!(sandbox.slots.state(1), SlotState::Attached);
}

/// (name, hypervisor calls that fail, unbinds that fail, calls of the undo)
type UndoRow = (&'static str, usize, usize, &'static [&'static str]);

#[tokio::test]
async fn an_attach_that_cannot_be_undone_keeps_the_slot_and_the_backend() {
    // The hypervisor answers neither the disk nor the placeholder; or the
    // placeholder cannot be put back, and then the hypervisor is not asked.
    let rows: [UndoRow; 2] = [
        ("no second answer", 2, 0, &PUT_BACK),
        ("no placeholder", 1, 1, &PUT_BACK[..1]),
    ];
    for (name, reopens, unbinds, undo) in rows {
        let mut sandbox = sandbox(2);
        answer(&sandbox.reopens, &[Answer::Fails; 2][..reopens]);
        answer(&sandbox.unbinds, &[Answer::Fails; 2][..unbinds]);
        let disk = backend(&sandbox.calls);

        let error = sandbox
            .slots
            .attach(1, DiskAccess::Write, DATA, disk)
            .await
            .unwrap_err();

        assert!(matches!(error, AttachError::Unconfirmed(_)), "{name}");
        assert!(!error.slot_unchanged(), "{name}");
        assert_eq!(log(&sandbox.calls), lines(&[&ATTACH, undo]), "{name}");
        assert_eq!(count(&sandbox.calls, "release"), 0, "{name}");
        assert_eq!(sandbox.slots.state(1), SlotState::Unconfirmed, "{name}");

        // The slot takes no other disk.
        clear(&sandbox.calls);
        let other = backend(&sandbox.calls);
        let error = sandbox
            .slots
            .attach(1, DiskAccess::Write, DATA, other)
            .await
            .unwrap_err();
        assert!(matches!(error, AttachError::SlotTaken(1)), "{name}");

        // A detach that succeeds frees it and releases the first backend.
        clear(&sandbox.calls);
        sandbox.slots.detach(1).await.unwrap();
        assert_eq!(
            log(&sandbox.calls),
            lines(&[&PUT_BACK, &["release"]]),
            "{name}"
        );
        assert_eq!(sandbox.slots.state(1), SlotState::Empty, "{name}");
    }
}

#[tokio::test]
async fn detach_puts_the_placeholder_back_before_it_releases_the_backend() {
    let mut sandbox = sandbox(2);
    let disk = backend(&sandbox.calls);
    sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();
    clear(&sandbox.calls);

    sandbox.slots.detach(1).await.unwrap();

    assert_eq!(log(&sandbox.calls), lines(&[&PUT_BACK, &["release"]]));
    assert_eq!(count(&sandbox.calls, "flush"), 0);
    assert_eq!(sandbox.slots.state(1), SlotState::Empty);

    // An empty slot is not detached a second time.
    clear(&sandbox.calls);
    let error = sandbox.slots.detach(1).await.unwrap_err();
    assert!(matches!(error, DetachError::NotAttached));
    assert!(error.disconnected());
    assert_eq!(log(&sandbox.calls), Vec::<String>::new());
}

#[tokio::test]
async fn a_detach_that_fails_keeps_the_disk_and_its_backend() {
    let mut sandbox = sandbox(2);
    let disk = backend(&sandbox.calls);
    sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();

    // The placeholder cannot be put back: nothing changed.
    clear(&sandbox.calls);
    answer(&sandbox.unbinds, &[Answer::Fails]);
    let error = sandbox.slots.detach(1).await.unwrap_err();
    assert!(matches!(error, DetachError::Unbind(_)));
    assert!(!error.disconnected());
    assert_eq!(log(&sandbox.calls), lines(&[&PUT_BACK[..1]]));
    assert_eq!(sandbox.slots.state(1), SlotState::Attached);

    // The hypervisor does not answer: it may serve the disk.
    clear(&sandbox.calls);
    answer(&sandbox.reopens, &[Answer::Fails]);
    let error = sandbox.slots.detach(1).await.unwrap_err();
    assert!(matches!(error, DetachError::Reopen(_)));
    assert!(!error.disconnected());
    assert_eq!(log(&sandbox.calls), lines(&[&PUT_BACK]));
    assert_eq!(sandbox.slots.state(1), SlotState::Unconfirmed);

    // The same detach again finishes.
    clear(&sandbox.calls);
    sandbox.slots.detach(1).await.unwrap();
    assert_eq!(log(&sandbox.calls), lines(&[&PUT_BACK, &["release"]]));
    assert_eq!(sandbox.slots.state(1), SlotState::Empty);
}

#[tokio::test(start_paused = true)]
async fn a_call_dropped_at_the_hypervisor_keeps_the_disk_in_the_slot() {
    let wait = Duration::from_secs(1);
    let mut sandbox = sandbox(2);

    // The caller gives up an attach that the hypervisor does not answer.
    answer(&sandbox.reopens, &[Answer::Hangs]);
    let disk = backend(&sandbox.calls);
    let attach = sandbox.slots.attach(1, DiskAccess::Write, DATA, disk);
    tokio::time::timeout(wait, attach).await.unwrap_err();
    assert_eq!(log(&sandbox.calls), lines(&[&ATTACH]));
    assert_eq!(sandbox.slots.state(1), SlotState::Unconfirmed);

    // The disk is still in the slot, so a detach takes it out.
    clear(&sandbox.calls);
    sandbox.slots.detach(1).await.unwrap();
    assert_eq!(log(&sandbox.calls), lines(&[&PUT_BACK, &["release"]]));

    // The same for a detach: the hypervisor may serve either file.
    let disk = backend(&sandbox.calls);
    sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();
    clear(&sandbox.calls);
    answer(&sandbox.reopens, &[Answer::Hangs]);
    let detach = sandbox.slots.detach(1);
    tokio::time::timeout(wait, detach).await.unwrap_err();
    assert_eq!(log(&sandbox.calls), lines(&[&PUT_BACK]));
    assert_eq!(sandbox.slots.state(1), SlotState::Unconfirmed);
}

#[tokio::test]
async fn a_release_that_fails_still_frees_the_slot() {
    let mut sandbox = sandbox(1);
    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Release;
    sandbox
        .slots
        .attach(0, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();

    let error = sandbox.slots.detach(0).await.unwrap_err();

    assert!(matches!(
        error,
        DetachError::Release(DriveError::Unavailable)
    ));
    assert!(error.disconnected());
    assert_eq!(sandbox.slots.state(0), SlotState::Empty);
}

#[tokio::test]
async fn a_flush_reaches_each_held_disk_and_names_the_one_that_fails() {
    let mut sandbox = sandbox(3);
    sandbox.slots.flush_paused().unwrap();
    assert_eq!(count(&sandbox.calls, "flush"), 0);

    for slot in [0, 2] {
        let disk = backend(&sandbox.calls);
        sandbox
            .slots
            .attach(slot, DiskAccess::Write, DATA, disk)
            .await
            .unwrap();
    }
    sandbox.slots.flush_paused().unwrap();
    assert_eq!(count(&sandbox.calls, "flush"), 2);

    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Flush;
    sandbox
        .slots
        .attach(1, DiskAccess::Write, DATA, disk)
        .await
        .unwrap();
    let error = sandbox.slots.flush_paused().unwrap_err();
    assert_eq!(error.slot, 1);
    assert!(matches!(error.source, DriveError::Unavailable));
}

#[tokio::test(flavor = "current_thread")]
async fn the_firecracker_client_reopens_a_slot_with_a_patch_of_its_drive() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("firecracker.socket");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let firecracker = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0_u8; 4096];
        let wanted = loop {
            let read = stream.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "the client closed before it sent a whole request");
            request.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8(request.clone()).unwrap();
            if let Some((head, body)) = text.split_once("\r\n\r\n")
                && body.ends_with('}')
            {
                break (head.to_owned(), body.to_owned());
            }
        };
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await
            .unwrap();
        wanted
    });

    let client = FcApiClient::new(&socket);
    client.reopen_drive(&slot_names(3)).await.unwrap();

    // A client that sends nothing must fail the test, not hang it.
    let (head, body) = tokio::time::timeout(Duration::from_secs(5), firecracker)
        .await
        .expect("no PATCH reached the socket")
        .unwrap();
    assert_eq!(head.lines().next(), Some("PATCH /drives/slot_3 HTTP/1.1"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"drive_id": "slot_3", "path_on_host": "/slot_3.img"})
    );
}

#[tokio::test]
async fn a_bind_is_given_the_name_and_the_file_of_the_pinned_disk() {
    let mut sandbox = sandbox(2);
    let disk = backend(&sandbox.calls);
    disk.disk.set_len(3 * 4096).unwrap();
    let file = file_of(&disk.disk);
    assert_eq!(file.size, 3 * 4096);
    assert_eq!((file.device, file.inode), identity(&disk.disk));

    sandbox
        .slots
        .attach(1, DiskAccess::Write, "volume-7", disk)
        .await
        .unwrap();

    assert_eq!(
        bind_names(&sandbox.calls),
        vec![named("/slot_1.img", "volume-7", Some(file))]
    );
    assert_eq!(unbind_names(&sandbox.calls), Vec::new());
}

#[tokio::test]
async fn each_unbind_names_what_the_bind_of_its_slot_named() {
    let mut sandbox = sandbox(2);
    let mut at_bind = Vec::new();
    let mut disks = Vec::new();
    for (slot, name, bytes) in [(0, "first", 4096), (1, "second", 2 * 4096)] {
        let disk = backend(&sandbox.calls);
        disk.disk.set_len(bytes).unwrap();
        at_bind.push(named(
            &slot_names(slot).jail_path,
            name,
            Some(file_of(&disk.disk)),
        ));
        disks.push(disk.disk.try_clone().unwrap());
        sandbox
            .slots
            .attach(slot, DiskAccess::Write, name, disk)
            .await
            .unwrap();
    }
    assert_eq!(bind_names(&sandbox.calls), at_bind);
    assert_ne!(at_bind[0].2, at_bind[1].2);

    // The slot kept what the bind named and does not read the file again:
    // a file that grew since is still named as it was bound.
    disks[1].set_len(5 * 4096).unwrap();
    sandbox.slots.detach(1).await.unwrap();
    sandbox.slots.detach(0).await.unwrap();

    at_bind.reverse();
    assert_eq!(unbind_names(&sandbox.calls), at_bind);
}

#[tokio::test]
async fn the_undo_of_an_attach_names_what_its_bind_named() {
    let mut sandbox = sandbox(2);
    answer(&sandbox.reopens, &[Answer::Fails]);
    let disk = backend(&sandbox.calls);
    disk.disk.set_len(4096).unwrap();
    let file = file_of(&disk.disk);

    let error = sandbox
        .slots
        .attach(1, DiskAccess::Write, "volume-7", disk)
        .await
        .unwrap_err();

    assert!(matches!(error, AttachError::Reopen(_)));
    let at_bind = vec![named("/slot_1.img", "volume-7", Some(file))];
    assert_eq!(bind_names(&sandbox.calls), at_bind);
    assert_eq!(unbind_names(&sandbox.calls), at_bind);
}

#[tokio::test]
async fn a_restored_slot_names_the_file_that_the_restore_found() {
    let mut sandbox = sandbox(2);
    let disk = backend(&sandbox.calls);
    disk.disk.set_len(4096).unwrap();
    let file = file_of(&disk.disk);

    let state = sandbox.slots.restore(1, "volume-7", disk, true).unwrap();

    // The restore asked nothing of the jail.
    assert_eq!(state, SlotState::Attached);
    assert_eq!(log(&sandbox.calls), lines(&[&["prepare", "pinned"]]));
    assert_eq!(bind_names(&sandbox.calls), Vec::new());

    sandbox.slots.detach(1).await.unwrap();
    assert_eq!(
        unbind_names(&sandbox.calls),
        vec![named("/slot_1.img", "volume-7", Some(file))]
    );
}

#[tokio::test]
async fn a_restored_slot_whose_disk_did_not_open_names_no_file() {
    let mut sandbox = sandbox(2);
    let mut disk = backend(&sandbox.calls);
    disk.disk.set_len(4096).unwrap();
    disk.fault = BackendFault::Prepare;

    let state = sandbox.slots.restore(1, "volume-7", disk, true).unwrap();

    assert_eq!(state, SlotState::Unconfirmed);
    assert_eq!(log(&sandbox.calls), lines(&[&["prepare"]]));

    // The slot is still freed by a detach, and the unbind has the name to
    // go by.
    sandbox.slots.detach(1).await.unwrap();
    assert_eq!(
        unbind_names(&sandbox.calls),
        vec![named("/slot_1.img", "volume-7", None)]
    );
    assert_eq!(sandbox.slots.state(1), SlotState::Empty);
}

#[tokio::test]
async fn a_restored_slot_whose_disk_gave_no_endpoint_is_not_certain() {
    let mut sandbox = sandbox(2);
    let mut disk = backend(&sandbox.calls);
    disk.fault = BackendFault::Pinned;

    let state = sandbox.slots.restore(1, "volume-7", disk, true).unwrap();

    // The node could not say which file the slot holds.
    assert_eq!(state, SlotState::Unconfirmed);
    assert_eq!(log(&sandbox.calls), lines(&[&["prepare", "pinned"]]));

    sandbox.slots.detach(1).await.unwrap();
    assert_eq!(
        unbind_names(&sandbox.calls),
        vec![named("/slot_1.img", "volume-7", None)]
    );
}
