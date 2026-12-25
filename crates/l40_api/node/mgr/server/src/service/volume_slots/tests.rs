use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::io;
use std::os::fd::BorrowedFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use pplx_space_node_mgr_client::volume_slot_refusal::{CAUSE_METADATA, CauseClass};
use pplx_space_node_runtime_core::volume_slot::volumes::{
    GuestError, GuestMount, GuestUnmount, GuestVolumes, SandboxVolumes, SlotAnswer,
};
use pplx_space_node_runtime_core::volume_slot::{
    DiskFile, SlotHost, SlotHypervisor, SlotNames, VolumeSlots,
};
use pplx_space_sandbox_model::SandboxId;
use tonic::{Code, Request};

use super::super::NodeManagerService;
use super::super::tests::service_tests::{
    allocate_test_lease, bind_test_execution, root_request, service_for_unit_tests,
    stale_test_fence,
};
use super::*;
use crate::fc_api::FcApiError;
use crate::proto::node_manager_server::NodeManager;
use crate::proto::{ExecutionFence, GetVolumeSlotRequest, GetVolumeSlotResponse, VolumeSlotHeld};

/// The cause of a refusal, or nothing for an error that is no refusal.
fn cause(status: &Status) -> String {
    status
        .metadata()
        .get(CAUSE_METADATA)
        .map(|cause| cause.to_str().unwrap().to_owned())
        .unwrap_or_default()
}

fn refused<T>(answer: Result<T, Status>) -> String {
    match answer {
        Ok(_) => panic!("the call was not refused"),
        Err(status) => cause(&status),
    }
}

const ANOTHER_FILE: FileNumbers = FileNumbers {
    identity: FileIdentity {
        device: 1,
        inode: 1,
    },
    size: 4096,
};

/// Stands in for the kernel: one slot of one jail, with every act in its
/// order.
#[derive(Default)]
struct Fake {
    acts: RefCell<Vec<&'static str>>,
    shown: Option<FileNumbers>,
    process_ended: bool,
}

impl SlotJail for Fake {
    fn seen(&self, _name: &str) -> Result<Option<FileNumbers>, Status> {
        self.acts.borrow_mut().push("seen");
        Ok(self.shown)
    }

    fn confirm(&self) -> Result<(), Status> {
        self.acts.borrow_mut().push("confirm");
        if self.process_ended {
            return Err(Refusal::VmGone.status());
        }
        Ok(())
    }
}

#[test]
fn read_looks_once_then_checks_the_process() {
    let fake = Fake {
        shown: Some(ANOTHER_FILE),
        ..Fake::default()
    };

    assert_eq!(read(&fake, 0).unwrap(), Some(ANOTHER_FILE));
    assert_eq!(fake.acts.take(), ["seen", "confirm"]);

    // What a process that has ended showed does not count.
    let fake = Fake {
        process_ended: true,
        ..fake
    };
    assert_eq!(refused(read(&fake, 0)), "vm-gone");
}

// A slot's name, on a real file system.

fn pinned(file: &Path) -> FileNumbers {
    let found = std::fs::metadata(file).unwrap();
    FileNumbers {
        identity: FileIdentity {
            device: found.dev(),
            inode: found.ino(),
        },
        size: found.len(),
    }
}

fn open_directory(path: &Path) -> File {
    open_jail_root(path).unwrap()
}

#[test]
fn a_plain_file_at_the_slot_name_is_the_placeholder() {
    let jail = tempfile::tempdir().unwrap();
    std::fs::write(jail.path().join("slot_0.img"), []).unwrap();
    let view = open_directory(jail.path());

    assert_eq!(slot_file(&view, &slot_file_name(0)).unwrap(), None);
    assert_eq!(
        refused(slot_file(&view, &slot_file_name(1))),
        "no-such-slot"
    );
}

#[test]
fn a_thing_at_the_slot_name_that_is_no_regular_file_is_refused() {
    let jail = tempfile::tempdir().unwrap();
    std::fs::write(jail.path().join("target"), []).unwrap();
    std::os::unix::fs::symlink("target", jail.path().join("slot_0.img")).unwrap();
    std::os::unix::fs::symlink("missing", jail.path().join("slot_1.img")).unwrap();
    std::fs::create_dir(jail.path().join("slot_2.img")).unwrap();
    let view = open_directory(jail.path());

    for index in 0..3 {
        let answer = slot_file(&view, &slot_file_name(index));

        assert_eq!(refused(answer), "unsafe-slot", "slot {index}");
    }
}

/// A regular file of this host that is a mount point, by a fact that
/// [`slot_file`] does not read: the mount ID of the file is not the one of
/// its directory.
fn mounted_file() -> Option<PathBuf> {
    use rustix::fs::{AtFlags, StatxFlags, statx};

    let mount_id = |path: &Path| {
        statx(
            rustix::fs::CWD,
            path,
            AtFlags::SYMLINK_NOFOLLOW,
            StatxFlags::MNT_ID,
        )
        .ok()
        .map(|found| found.stx_mnt_id)
    };
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    mounts
        .lines()
        .filter_map(|line| line.split(' ').nth(4))
        .map(PathBuf::from)
        .find(|path| {
            std::fs::symlink_metadata(path).is_ok_and(|found| found.is_file())
                && path
                    .parent()
                    .is_some_and(|parent| mount_id(parent) != mount_id(path))
        })
}

#[test]
fn a_file_mounted_at_a_name_is_read_with_the_numbers_of_the_mounted_file() {
    let Some(file) = mounted_file() else {
        println!("MOUNTED FILE NOT RUN: this host has no regular file that is a mount point");
        return;
    };
    let view = open_directory(file.parent().unwrap());
    let name = file.file_name().unwrap().to_str().unwrap();

    let seen = slot_file(&view, name).unwrap();

    assert_eq!(seen, Some(pinned(&file)));
    println!("mounted file run in full: {}", file.display());
}

#[cfg(target_os = "linux")]
#[test]
fn a_number_that_the_kernel_did_not_report_gives_no_look_at_a_slot() {
    use rustix::fs::{AtFlags, StatxFlags, statx};

    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("slot_0.img"), b"placeholder").unwrap();
    let view = open_directory(directory.path());
    let wanted = StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE;
    let found = || statx(&view, "slot_0.img", AtFlags::SYMLINK_NOFOLLOW, wanted).unwrap();

    let whole = slot_look_of(&found()).unwrap();
    assert!(!whole.mounted);
    assert_eq!(whole.numbers, pinned(&directory.path().join("slot_0.img")));

    for missing in [StatxFlags::TYPE, StatxFlags::INO, StatxFlags::SIZE] {
        let mut answer = found();
        answer.stx_mask &= !missing.bits();
        let status = slot_look_of(&answer).unwrap_err();
        assert_eq!(status.code(), Code::Internal, "{missing:?}");
        assert_eq!(cause(&status), "", "{missing:?}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_kernel_that_does_not_say_whether_a_name_is_a_mount_point_is_named() {
    use rustix::fs::{AtFlags, StatxAttributes, StatxFlags, statx};

    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("slot_0.img"), b"placeholder").unwrap();
    let view = open_directory(directory.path());
    let wanted = StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE;
    let mut answer = statx(&view, "slot_0.img", AtFlags::SYMLINK_NOFOLLOW, wanted).unwrap();
    answer
        .stx_attributes_mask
        .remove(StatxAttributes::MOUNT_ROOT);

    let status = slot_look_of(&answer).unwrap_err();

    assert_eq!(cause(&status), "host-mount-unsupported");
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(CauseClass::of(&status), CauseClass::Unchanged);
}

// The jail's own view.

/// Stands in for the process table.
struct Process {
    registered: Cell<u32>,
    /// The registration names this number after the pin.
    registered_after_pin: Option<u32>,
    /// The answer of the open of the process root. It is opened one time.
    root: RefCell<Option<io::Result<File>>>,
    /// Whether the process runs, for each time it is asked. Then it runs.
    runs: RefCell<VecDeque<bool>>,
    calls: RefCell<Vec<&'static str>>,
}

impl Process {
    fn with_root(root: io::Result<File>) -> Self {
        Self {
            registered: Cell::new(41),
            registered_after_pin: None,
            root: RefCell::new(Some(root)),
            runs: RefCell::default(),
            calls: RefCell::default(),
        }
    }
}

impl JailedProcess for Process {
    type Pin = u32;

    fn registered(&self) -> Result<u32, Status> {
        self.calls.borrow_mut().push("registered");
        Ok(self.registered.get())
    }

    fn pin(&self, pid: u32) -> Result<u32, Status> {
        self.calls.borrow_mut().push("pin");
        if let Some(next) = self.registered_after_pin {
            self.registered.set(next);
        }
        Ok(pid)
    }

    fn open_root(&self, _pin: &u32) -> io::Result<File> {
        self.calls.borrow_mut().push("open_root");
        self.root.borrow_mut().take().unwrap()
    }

    fn runs(&self, _pin: &u32) -> Result<bool, Status> {
        self.calls.borrow_mut().push("runs");
        Ok(self.runs.borrow_mut().pop_front().unwrap_or(true))
    }
}

fn error(errno: i32) -> io::Error {
    io::Error::from_raw_os_error(errno)
}

/// A jail root with the placeholder of slot 0.
fn jail_root() -> tempfile::TempDir {
    let jail = tempfile::tempdir().unwrap();
    std::fs::write(jail.path().join("slot_0.img"), []).unwrap();
    jail
}

#[test]
fn the_view_is_the_root_of_the_registered_process_and_each_call_ends_with_the_process_check() {
    let root = jail_root();
    let process = Process::with_root(open_jail_root(root.path()));

    let jail = KernelJail::open(&process, open_jail_root(root.path()))
        .ok()
        .unwrap();

    assert_eq!(
        process.calls.take(),
        ["registered", "pin", "registered", "open_root", "runs"]
    );
    assert_eq!(read(&jail, 0).unwrap(), None);
    assert_eq!(process.calls.take(), ["runs"]);
}

#[test]
fn a_root_of_the_process_that_may_not_be_opened_is_a_refusal_and_never_a_slot_state() {
    let root = jail_root();
    for errno in [libc::EACCES, libc::EPERM] {
        let process = Process::with_root(Err(error(errno)));

        let answer = KernelJail::open(&process, open_jail_root(root.path()));

        assert_eq!(refused(answer), "jail-view-denied", "errno {errno}");
    }
}

#[test]
fn a_root_that_cannot_be_read_on_either_side_is_a_refusal() {
    let root = jail_root();
    let missing = root.path().join("missing");

    // The root of the process.
    let process = Process::with_root(Err(error(libc::ENOENT)));
    let answer = KernelJail::open(&process, open_jail_root(root.path()));
    assert_eq!(refused(answer), "jail-view-unreadable");

    // The jail root of this process.
    let process = Process::with_root(open_jail_root(root.path()));
    let answer = KernelJail::open(&process, open_jail_root(&missing));
    assert_eq!(refused(answer), "jail-view-unreadable");
    let process = Process::with_root(open_jail_root(root.path()));
    let answer = KernelJail::open(&process, Err(error(libc::EACCES)));
    assert_eq!(refused(answer), "jail-view-denied");

    // Both: two roots that failed in one way are not one root.
    let process = Process::with_root(open_jail_root(&missing));
    let answer = KernelJail::open(&process, open_jail_root(&missing));
    assert_eq!(refused(answer), "jail-view-unreadable");
}

#[test]
fn a_link_at_the_jail_root_is_not_followed() {
    let root = jail_root();
    let link = root.path().join("link");
    std::os::unix::fs::symlink(root.path(), &link).unwrap();
    let process = Process::with_root(open_jail_root(root.path()));

    let answer = KernelJail::open(&process, open_jail_root(&link));

    assert_eq!(refused(answer), "jail-view-unreadable");
}

#[test]
fn a_process_whose_root_is_another_directory_is_not_in_the_sandbox_jail() {
    let root = jail_root();
    let another = jail_root();
    let process = Process::with_root(open_jail_root(another.path()));

    let answer = KernelJail::open(&process, open_jail_root(root.path()));

    assert_eq!(refused(answer), "not-the-sandbox-jail");
}

#[test]
fn a_registration_that_names_another_process_after_the_pin_is_refused_before_any_open() {
    let root = jail_root();
    let process = Process {
        registered_after_pin: Some(42),
        ..Process::with_root(open_jail_root(root.path()))
    };

    let answer = KernelJail::open(&process, open_jail_root(root.path()));

    assert_eq!(refused(answer), "not-running");
    assert_eq!(process.calls.take(), ["registered", "pin", "registered"]);
}

#[test]
fn only_the_check_of_the_pinned_process_says_that_the_process_is_gone() {
    let root = jail_root();

    // The process ended by the time its root was opened.
    let process = Process::with_root(open_jail_root(root.path()));
    process.runs.borrow_mut().push_back(false);
    let answer = KernelJail::open(&process, open_jail_root(root.path()));
    assert_eq!(refused(answer), "vm-gone");

    // The process ended after the slot was read: the last check of a call.
    let process = Process::with_root(open_jail_root(root.path()));
    let jail = KernelJail::open(&process, open_jail_root(root.path()))
        .ok()
        .unwrap();
    process.runs.borrow_mut().push_back(false);
    assert_eq!(refused(read(&jail, 0)), "vm-gone");

    // A registration that names another process says nothing of the one
    // that was pinned.
    let process = Process {
        registered_after_pin: Some(42),
        ..Process::with_root(open_jail_root(root.path()))
    };
    let answer = KernelJail::open(&process, open_jail_root(root.path()));
    assert_eq!(refused(answer), "not-running");
}

#[test]
fn a_link_at_the_slot_name_in_the_jail_ends_the_read_in_a_refusal() {
    let root = tempfile::tempdir().unwrap();
    // The sandbox's user puts a link at the slot's name. The link leads to
    // a regular file, so a read that follows it sees a placeholder.
    std::fs::write(root.path().join("target"), []).unwrap();
    std::os::unix::fs::symlink("target", root.path().join("slot_0.img")).unwrap();
    let process = Process::with_root(open_jail_root(root.path()));
    let jail = KernelJail::open(&process, open_jail_root(root.path()))
        .ok()
        .unwrap();

    assert_eq!(refused(read(&jail, 0)), "unsafe-slot");
}

/// A process of this user, by the process table of this host.
struct Child(std::process::Child);

impl JailedProcess for Child {
    type Pin = u32;

    fn registered(&self) -> Result<u32, Status> {
        Ok(self.0.id())
    }

    fn pin(&self, pid: u32) -> Result<u32, Status> {
        Ok(pid)
    }

    fn open_root(&self, pin: &u32) -> io::Result<File> {
        open_process_root(*pin)
    }

    fn runs(&self, _pin: &u32) -> Result<bool, Status> {
        Ok(true)
    }
}

#[test]
fn the_root_of_a_running_process_is_opened_and_read_as_a_view() {
    let mut child = match std::process::Command::new("sleep").arg("60").spawn() {
        Ok(child) => Child(child),
        Err(error) => {
            println!("PROCESS ROOT NOT RUN: this host starts no child process ({error})");
            return;
        }
    };
    // The proof that this host shows a process the root of its child, made
    // without the code under test.
    let shown = std::fs::metadata(format!("/proc/{}/root/.", child.0.id()));

    // The child has the root directory of this process.
    let jail = KernelJail::open(&child, open_jail_root(Path::new("/")));
    let read_through_the_root = jail.and_then(|jail| read(&jail, 0));
    let another = jail_root();
    let another_root = KernelJail::open(&child, open_jail_root(another.path())).map(drop);
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    if let Err(error) = shown {
        println!("PROCESS ROOT NOT RUN: this host does not show the root of a child ({error})");
        return;
    }

    // The root directory of this host has no slot.
    assert_eq!(refused(read_through_the_root), "no-such-slot");
    assert_eq!(refused(another_root), "not-the-sandbox-jail");
}

#[test]
fn the_root_of_a_process_is_opened_as_a_directory_that_only_names_a_place() {
    use rustix::fs::{OFlags, fcntl_getfl};

    let root = open_process_root(std::process::id()).unwrap();

    // Both flags: the open gives no read through it, and it is refused for
    // a thing that is no directory.
    let flags = fcntl_getfl(&root).unwrap();
    assert!(
        flags.contains(OFlags::PATH | OFlags::DIRECTORY),
        "{flags:?}"
    );
}

// The sandbox's lock.

/// What another task holds while a call waits.
#[derive(Clone, Copy, Debug)]
enum Holder {
    /// The exclusive work claim, as a cleanup or a reset holds it.
    Claim,
    /// The exclusive side of the sandbox's gate, as a cleanup holds it.
    Gate,
    /// The VM lock alone. The gate is free.
    VmLock,
}

async fn vm_lock(service: &NodeManagerService, sandbox_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    NodeManagerService::sandbox_cgroup_family_lock(&service.sandbox_vm_cgroup_locks, sandbox_id)
        .await
}

/// Takes what `holder` holds. It is held until the answer is dropped.
async fn hold(
    service: &NodeManagerService,
    sandbox_id: &str,
    holder: Holder,
) -> Box<dyn std::any::Any> {
    match holder {
        Holder::Claim => Box::new(service.claim_sandbox_mutation(sandbox_id).unwrap()),
        Holder::Gate => Box::new(service.lock_sandbox_cgroups(sandbox_id).await),
        Holder::VmLock => Box::new(vm_lock(service, sandbox_id).await.lock_owned().await),
    }
}

/// Fails unless each part that `holder` does not hold can be taken at once:
/// the call that waited holds none of them.
async fn nothing_is_held_beside(service: &NodeManagerService, sandbox_id: &str, holder: Holder) {
    if !matches!(holder, Holder::Gate) {
        let gate = service.sandbox_cgroup_gate_lock(sandbox_id).await;
        drop(gate.try_write_owned().expect("the gate is free"));
    }
    if !matches!(holder, Holder::VmLock) {
        let lock = vm_lock(service, sandbox_id).await;
        drop(lock.try_lock_owned().expect("the VM lock is free"));
    }
    if !matches!(holder, Holder::Claim) {
        drop(service.claim_sandbox_mutation(sandbox_id).unwrap());
    }
}

/// The longest time a test waits for an answer. A call that waits for a
/// lock without a bound fails its test here and does not hang the run.
const ANSWER_LIMIT: Duration = LOCK_WAIT_LIMIT
    .saturating_add(WORK_LIMIT)
    .saturating_add(Duration::from_secs(1));

/// The answer of `call`, and how long it took.
async fn answer_of<T>(what: &str, call: impl Future<Output = T>) -> (T, Duration) {
    let start = tokio::time::Instant::now();
    let Ok(answer) = tokio::time::timeout(ANSWER_LIMIT, call).await else {
        panic!("{what}: no answer within {ANSWER_LIMIT:?}");
    };
    (answer, start.elapsed())
}

/// The read call of the slot `slot_index`, as a request of the sandbox
/// manager.
async fn read_slot(
    service: &NodeManagerService,
    sandbox_id: &str,
    fence: Option<&ExecutionFence>,
    slot_index: u32,
) -> Result<GetVolumeSlotResponse, Status> {
    service
        .get_volume_slot(root_request(GetVolumeSlotRequest {
            sandbox_id: sandbox_id.to_owned(),
            execution_fence: fence.cloned(),
            slot_index,
        }))
        .await
        .map(tonic::Response::into_inner)
}

struct NoJail;

impl SlotHost for NoJail {
    fn bind(&mut self, _: &str, _: &str, _: DiskFile, _: BorrowedFd<'_>) -> io::Result<()> {
        Ok(())
    }

    fn unbind(&mut self, _: &str, _: &str, _: Option<DiskFile>) -> io::Result<()> {
        Ok(())
    }
}

struct NoHypervisor;

impl SlotHypervisor for NoHypervisor {
    async fn reopen_drive(&self, _: &SlotNames) -> Result<(), FcApiError> {
        Ok(())
    }
}

struct NoGuest;

impl GuestVolumes for NoGuest {
    async fn check_path(&self, _: &str) -> Result<(), GuestError> {
        Ok(())
    }

    async fn mount(&self, _: &GuestMount) -> Result<(), GuestError> {
        Ok(())
    }

    async fn unmount(&self, _: &GuestUnmount) -> Result<(), GuestError> {
        Ok(())
    }
}

/// Gives the node manager its memory of a sandbox with two empty slots.
fn remember(service: &NodeManagerService, sandbox_id: &str) {
    let slots = VolumeSlots::new(2, NoJail, NoHypervisor);
    let reader = SandboxVolumes::new(sandbox_id, slots, NoGuest).slot_reader();
    service
        .volume_slot_readers
        .lock()
        .unwrap()
        .insert(sandbox_id.to_owned(), reader);
}

/// The answer of a call that did not look at the jail and knows of no volume
/// in the slot. It never says that the slot is empty.
fn without_the_file(sandbox_id: &str, fence: &ExecutionFence) -> GetVolumeSlotResponse {
    GetVolumeSlotResponse {
        bound: None,
        file_read: false,
        held: VolumeSlotHeld::NotKnown.into(),
        volume_id: String::new(),
        counter: 0,
        sandbox_id: sandbox_id.to_owned(),
        execution_id: fence.execution_id.clone(),
    }
}

#[test]
fn an_answer_that_says_nothing_of_the_holder_says_not_known() {
    assert_eq!(VolumeSlotHeld::default(), VolumeSlotHeld::NotKnown);
    assert_eq!(
        GetVolumeSlotResponse::default().held(),
        VolumeSlotHeld::NotKnown
    );
}

/// While `holder` holds the sandbox the call does not look at the jail and
/// says so. The node manager's memory says that the slot is empty, and with no
/// look the answer does not. The call holds nothing then.
async fn the_call_answers_without_the_file_behind(holder: Holder) {
    let what = format!("behind {holder:?}");
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    remember(&service, &sandbox_id);
    let held = hold(&service, &sandbox_id, holder).await;

    let call = read_slot(&service, &sandbox_id, Some(&fence), 0);
    let (answer, waited) = answer_of(&what, call).await;

    assert_eq!(answer.unwrap(), without_the_file(&sandbox_id, &fence));
    // One bound for all the waits, not one bound for each.
    assert!(
        waited >= LOCK_WAIT_LIMIT && waited < LOCK_WAIT_LIMIT * 2,
        "{what}: {waited:?}"
    );
    nothing_is_held_beside(&service, &sandbox_id, holder).await;

    // The fence is checked also then.
    for other in [Some(stale_test_fence()), None] {
        let call = read_slot(&service, &sandbox_id, other.as_ref(), 0);
        let (answer, _) = answer_of(&what, call).await;
        assert_eq!(refused(answer), "stale-fence", "{what}: {other:?}");
    }

    drop(held);
    // The call gets past the lock now, to the lease that is not there.
    let call = read_slot(&service, &sandbox_id, Some(&fence), 0);
    let (answer, _) = answer_of(&what, call).await;
    assert_eq!(refused(answer), "not-running", "{what}");
}

#[tokio::test(start_paused = true)]
async fn a_call_behind_a_held_work_claim_answers_without_the_file_and_holds_nothing() {
    the_call_answers_without_the_file_behind(Holder::Claim).await;
}

#[tokio::test(start_paused = true)]
async fn a_call_behind_the_held_gate_answers_without_the_file_and_holds_nothing() {
    the_call_answers_without_the_file_behind(Holder::Gate).await;
}

#[tokio::test(start_paused = true)]
async fn a_call_behind_the_held_vm_lock_answers_without_the_file_and_lets_the_gate_go() {
    the_call_answers_without_the_file_behind(Holder::VmLock).await;
}

#[tokio::test(start_paused = true)]
async fn a_busy_call_after_a_restart_says_neither_empty_nor_mountable() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    let _claim = hold(&service, &sandbox_id, Holder::Claim).await;

    // As after a start of the node manager: it remembers no sandbox.
    let answer = read_slot(&service, &sandbox_id, Some(&fence), 0).await;

    assert_eq!(answer.unwrap(), without_the_file(&sandbox_id, &fence));
}

#[tokio::test]
async fn the_memory_of_a_slot_is_the_one_of_its_own_sandbox() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();

    assert_eq!(service.held_in_slot(&sandbox_id, 0), None);
    remember(&service, &SandboxId::new().to_string());
    assert_eq!(service.held_in_slot(&sandbox_id, 0), None);
    remember(&service, &sandbox_id);
    assert_eq!(
        service.held_in_slot(&sandbox_id, 1),
        Some(SlotAnswer::Empty)
    );
    // A slot that the sandbox does not have is never empty.
    assert_eq!(
        service.held_in_slot(&sandbox_id, 2),
        Some(SlotAnswer::NotKnown)
    );
}

#[tokio::test(start_paused = true)]
async fn a_fence_that_is_not_the_current_one_answers_the_stale_word() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    bind_test_execution(&service, &sandbox_id);

    let answer = read_slot(&service, &sandbox_id, Some(&stale_test_fence()), 0).await;

    let status = answer.unwrap_err();
    assert_eq!(cause(&status), "stale-fence");
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(CauseClass::of(&status), CauseClass::Unchanged);
}

#[tokio::test(start_paused = true)]
async fn a_sandbox_name_or_a_fence_that_cannot_be_read_is_not_a_stale_fence() {
    let unreadable_fence = ExecutionFence {
        execution_id: "not an execution".to_owned(),
        previous_id: None,
    };
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    let other_case = sandbox_id.to_uppercase();

    // Hex digits and dashes, and no sandbox identifier.
    for (name, fence) in [
        ("0123-4567-89ab", &fence),
        (other_case.as_str(), &fence),
        (sandbox_id.as_str(), &unreadable_fence),
    ] {
        let answer = read_slot(&service, name, Some(fence), 0).await;
        assert_eq!(refused(answer), "", "{name} {fence:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_manager_that_shuts_down_answers_with_no_cause() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    service.pool.shutdown_token.cancel();

    let call = read_slot(&service, &sandbox_id, Some(&fence), 0);
    let (answer, waited) = answer_of("shutdown", call).await;

    // The tree's own answer, as it is: it says nothing of the slot.
    let status = answer.unwrap_err();
    assert!(status.metadata().get(CAUSE_METADATA).is_none());
    assert_eq!(CauseClass::of(&status), CauseClass::Unknown);
    assert_eq!(status.code(), Code::Unavailable);
    assert!(waited < LOCK_WAIT_LIMIT, "{waited:?}");
}

#[tokio::test(start_paused = true)]
async fn a_look_that_does_not_end_is_a_timeout_and_the_next_call_is_not_held_by_it() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    let (go, gate) = tokio::sync::oneshot::channel::<()>();
    let work = service.locked_slot_work(
        sandbox_id.clone(),
        Some(fence.clone()),
        async move |_service, _sandbox_id, lock| {
            let _lock = lock;
            gate.await
                .map_err(|_| Status::internal("the step was dropped"))
        },
    );

    let (answer, waited) = answer_of("a step that waits", work).await;

    let status = answer.unwrap_err();
    assert_eq!(cause(&status), "step-timeout");
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert_eq!(CauseClass::of(&status), CauseClass::Unknown);
    assert!(
        waited >= WORK_LIMIT && waited < WORK_LIMIT + Duration::from_secs(1),
        "{waited:?}"
    );
    // The step runs on with the lock.
    let call = read_slot(&service, &sandbox_id, Some(&fence), 0);
    let (answer, _) = answer_of("behind the step", call).await;
    assert!(!answer.unwrap().file_read);
    go.send(()).unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_call_that_waits_for_the_lock_and_works_within_the_limit_has_its_own_answer() {
    let edge = Duration::from_millis(1);
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    // Another holder lets the sandbox go right before the bound of the wait,
    // and the step takes all of the limit of the work but the edge: the
    // limit of the work starts when the wait ends.
    let held = hold(&service, &sandbox_id, Holder::VmLock).await;
    let let_go = async {
        tokio::time::sleep(LOCK_WAIT_LIMIT - edge).await;
        drop(held);
    };
    let work = service.locked_slot_work(
        sandbox_id.clone(),
        Some(fence),
        async move |_service, _sandbox_id, lock| {
            let _lock = lock;
            tokio::time::sleep(WORK_LIMIT - edge).await;
            Ok(())
        },
    );

    let ((answer, waited), ()) = tokio::join!(answer_of("within both limits", work), let_go);

    answer.unwrap();
    assert!(
        waited >= LOCK_WAIT_LIMIT + WORK_LIMIT - edge * 2 && waited < LOCK_WAIT_LIMIT + WORK_LIMIT,
        "{waited:?}"
    );
}

// The lease of the call.

/// A sandbox identifier in the one spelling that a call takes.
pub(super) const NAMED: &str = "0190abcd-ef12-7a3b-8c4d-0123456789ab";

/// The read for the sandbox [`NAMED`], which has a current execution and no
/// lease under its own identifier. The one lease of the node is stored under
/// `other`. This fails unless that lease is after the call what it was before
/// it.
async fn read_with_a_lease_under(other: &str) -> String {
    assert_ne!(other, NAMED);
    let service = service_for_unit_tests().await;
    allocate_test_lease(&service, other);
    let fence = bind_test_execution(&service, NAMED);
    let before = service.pool.get_record(other).unwrap();

    let answer = read_slot(&service, NAMED, Some(&fence), 0).await;

    let after = service.pool.get_record(other).unwrap();
    assert!(before.is_some(), "the lease is stored");
    assert_eq!(format!("{after:?}"), format!("{before:?}"));
    refused(answer)
}

#[tokio::test]
async fn a_read_for_a_sandbox_without_a_lease_answers_the_not_running_word() {
    let service = service_for_unit_tests().await;
    let fence = bind_test_execution(&service, NAMED);

    let answer = read_slot(&service, NAMED, Some(&fence), 0).await;

    assert_eq!(refused(answer), "not-running");
}

#[tokio::test]
async fn a_sandbox_with_no_volume_is_left_as_it_was_by_a_read() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    allocate_test_lease(&service, &sandbox_id);
    let fence = bind_test_execution(&service, &sandbox_id);
    let before = service.pool.get_record(&sandbox_id).unwrap();

    // The call gets to the look at the jail. No hypervisor is registered for
    // the sandbox here, so the look ends in a refusal.
    let answer = read_slot(&service, &sandbox_id, Some(&fence), 0).await;

    assert_eq!(refused(answer), "not-running");
    let after = service.pool.get_record(&sandbox_id).unwrap();
    assert!(before.is_some(), "the lease is stored");
    assert_eq!(format!("{after:?}"), format!("{before:?}"));
    // The work claim, the gate and the VM lock are free for the next call of
    // the sandbox.
    drop(service.claim_sandbox_mutation(&sandbox_id).unwrap());
    drop(service.lock_sandbox_cgroups(&sandbox_id).await);
    drop(vm_lock(&service, &sandbox_id).await.try_lock().unwrap());
}

#[tokio::test]
async fn a_lease_under_an_identifier_that_is_only_close_is_not_the_lease_of_the_read() {
    for other in [
        format!("{NAMED}0"),
        NAMED.to_uppercase(),
        format!("{NAMED} "),
    ] {
        assert_eq!(
            read_with_a_lease_under(&other).await,
            "not-running",
            "{other:?}"
        );
    }
}

/// A service whose node has two slots, each with a lease: the first lease
/// is stored under [`NAMED`], the second under the identifier that is
/// longer by one character. Each lease is given as its claim gave it.
pub(super) async fn service_with_two_leases() -> (
    NodeManagerService,
    crate::net::SlotInfo,
    crate::net::SlotInfo,
) {
    let mut service = service_for_unit_tests().await;
    service.pool = crate::slot_pool::NetworkPool::open_in_memory_for_test(
        crate::slot_pool::NetworkPoolConfig::new(2),
    );
    service.pool.set_all_slots_ready_for_test();
    let longer = format!("{NAMED}0");
    let [first, second] = [NAMED, longer.as_str()].map(|sandbox_id| {
        let reservation = crate::slot_pool::NewLeaseMemoryReservation {
            memory_reservation_mib: 8320,
        };
        let claim = service
            .pool
            .claim_allocation(sandbox_id, None, Some(reservation))
            .unwrap();
        match claim {
            crate::slot_pool::ClaimedSlotAllocation::Complete(lease) => lease,
            crate::slot_pool::ClaimedSlotAllocation::Ephemeral(_) => {
                panic!("the claim of a ready slot of the pool is complete at once")
            }
        }
    });
    assert_eq!(first.sandbox_id, NAMED);
    assert_eq!(second.sandbox_id, longer);
    assert_ne!(first.slot, second.slot);
    (service, first, second)
}

// The call through the server.

#[tokio::test]
async fn a_read_through_the_server_is_answered_by_the_read_call() {
    let service = service_for_unit_tests().await;
    // A slot index that no sandbox can have: the answer needs no VM.
    let request = root_request(GetVolumeSlotRequest {
        slot_index: 256,
        ..Default::default()
    });

    let answer = <NodeManagerService as NodeManager>::get_volume_slot(&service, request).await;

    assert_eq!(refused(answer), "no-such-slot");
}

#[tokio::test]
async fn a_caller_that_the_node_does_not_know_is_not_answered() {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    remember(&service, &sandbox_id);
    let request = Request::new(GetVolumeSlotRequest {
        sandbox_id,
        slot_index: 0,
        execution_fence: None,
    });

    let answer = service.get_volume_slot(request).await;

    let status = answer.unwrap_err();
    assert!(
        matches!(
            status.code(),
            Code::Unauthenticated | Code::PermissionDenied
        ),
        "{status:?}"
    );
}
