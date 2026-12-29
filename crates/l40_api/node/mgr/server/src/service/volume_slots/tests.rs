use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::io;
use std::os::fd::BorrowedFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use pplx_space_node_mgr_client::volume_slot_refusal::{CAUSE_METADATA, CauseClass};
use pplx_space_node_runtime_core::volume_slot::volumes::{
    GuestError, GuestMount, GuestUnmount, GuestVolumes, SandboxVolumes, SlotAnswer, SlotHolder,
};
use pplx_space_node_runtime_core::volume_slot::{
    DiskFile, SlotHost, SlotHypervisor, SlotNames, VolumeSlots,
};
use pplx_space_sandbox_model::SandboxId;
use tonic::{Code, Request};

use super::super::NodeManagerService;
use super::super::cleanup_helpers::{cleanup_jail_root, unmount_if_present};
use super::super::tests::service_tests::{
    allocate_test_lease, bind_test_execution, root_request, service_for_unit_tests,
    stale_test_fence,
};
use super::handlers::Look;
use super::*;
use crate::fc_api::FcApiError;
use crate::proto::node_manager_server::NodeManager;
use crate::proto::{
    CleanupSandboxRequest, ExecutionFence, GetVolumeSlotRequest, GetVolumeSlotResponse,
    ReleaseRequest, StopProcessRequest, VolumeSlotHeld,
};
use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
use pplx_space_uds_peer_auth::PeerIdentity;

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

// Before Linux 4.11 there is no statx, so the host lacks what the look needs as
// much as one whose statx says nothing of mounts.
#[cfg(target_os = "linux")]
#[test]
fn a_kernel_with_no_statx_is_named_and_another_stat_error_is_not() {
    let status = stat_failed(rustix::io::Errno::NOSYS);
    assert_eq!(cause(&status), "host-mount-unsupported");

    let status = stat_failed(rustix::io::Errno::IO);
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(cause(&status), "");
}

/// A regular file of this host that is a mount point, by a fact that
/// [`slot_file`] does not read: the mount ID of the file is not the one of
/// its directory.
#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
#[test]
fn a_block_device_at_a_slot_counts_only_as_a_mount() {
    use rustix::fs::{AtFlags, FileType, StatxAttributes, StatxFlags, statx};

    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("slot_0.img"), b"placeholder").unwrap();
    let view = open_directory(directory.path());
    let wanted = StatxFlags::TYPE | StatxFlags::INO | StatxFlags::SIZE;
    // The kernel's answer for a real file, turned into the one for a block
    // device that no mount is on.
    let found = || {
        let mut answer = statx(&view, "slot_0.img", AtFlags::SYMLINK_NOFOLLOW, wanted).unwrap();
        answer.stx_mode = u16::try_from(FileType::BlockDevice.as_raw_mode()).unwrap();
        answer
            .stx_attributes_mask
            .insert(StatxAttributes::MOUNT_ROOT);
        answer.stx_attributes.remove(StatxAttributes::MOUNT_ROOT);
        answer
    };

    let status = slot_look_of(&found()).unwrap_err();
    assert_eq!(cause(&status), "unsafe-slot");

    let mut mounted = found();
    mounted.stx_attributes.insert(StatxAttributes::MOUNT_ROOT);
    assert!(slot_look_of(&mounted).unwrap().mounted);
}

// The jail's own view.

/// Stands in for the process table.
struct Process {
    registered: Cell<u32>,
    /// The registration names this number after the pin.
    registered_after_pin: Option<u32>,
    /// The registered number is in the sandbox's cgroup no more after the pin.
    unregistered_after_pin: bool,
    /// The answer of the pin, when it is not a hold on the process.
    pin_answer: Option<Status>,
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
            unregistered_after_pin: false,
            pin_answer: None,
            root: RefCell::new(Some(root)),
            runs: RefCell::default(),
            calls: RefCell::default(),
        }
    }
}

impl JailedProcess for Process {
    type Pin = u32;

    fn registered(&self) -> Result<u32, Status> {
        let pinned = self.calls.borrow().contains(&"pin");
        self.calls.borrow_mut().push("registered");
        if pinned && self.unregistered_after_pin {
            return Err(Refusal::NotRunning.status());
        }
        Ok(self.registered.get())
    }

    fn pin(&self, pid: u32) -> Result<u32, Status> {
        self.calls.borrow_mut().push("pin");
        if let Some(next) = self.registered_after_pin {
            self.registered.set(next);
        }
        match &self.pin_answer {
            Some(refused) => Err(refused.clone()),
            None => Ok(pid),
        }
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
        .unwrap()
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

// A process number can be another process's by the time it is pinned. Then
// nothing is looked at, and no root is opened.
#[test]
fn a_number_that_is_not_the_registered_process_after_the_pin_gives_no_view() {
    let root = jail_root();
    let process = |change: fn(&mut Process)| {
        let mut process = Process::with_root(open_jail_root(root.path()));
        change(&mut process);
        process
    };
    for (what, process, calls) in [
        (
            "the pinned process is not the sandbox's hypervisor",
            process(|p| p.pin_answer = Some(Refusal::NotRunning.status())),
            vec!["registered", "pin"],
        ),
        (
            "the registration names another number",
            process(|p| p.registered_after_pin = Some(42)),
            vec!["registered", "pin", "registered"],
        ),
        (
            "the number is not in the sandbox's cgroup",
            process(|p| p.unregistered_after_pin = true),
            vec!["registered", "pin", "registered"],
        ),
    ] {
        let view = KernelJail::open(&process, open_jail_root(root.path())).unwrap();

        assert!(view.is_none(), "{what}");
        assert_eq!(process.calls.take(), calls, "{what}");
    }

    // A pin that could not inspect the process is an error, and no answer.
    let process = process(|p| p.pin_answer = Some(Status::unavailable("no inspection")));
    let answer = KernelJail::open(&process, open_jail_root(root.path()));
    assert_eq!(answer.map(drop).unwrap_err().code(), Code::Unavailable);
}

#[test]
fn a_process_that_does_not_run_after_the_open_of_its_root_gives_no_view() {
    let root = jail_root();
    for opened in [open_jail_root(root.path()), Err(error(libc::ENOENT))] {
        let process = Process::with_root(opened);
        process.runs.borrow_mut().push_back(false);

        let view = KernelJail::open(&process, open_jail_root(root.path())).unwrap();

        assert!(view.is_none());
    }
}

#[test]
fn only_the_check_after_the_read_says_that_the_process_is_gone() {
    let root = jail_root();
    let process = Process::with_root(open_jail_root(root.path()));
    let jail = KernelJail::open(&process, open_jail_root(root.path()))
        .unwrap()
        .unwrap();
    process.runs.borrow_mut().push_back(false);
    assert_eq!(refused(read(&jail, 0)), "vm-gone");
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
        .unwrap()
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
    let read_through_the_root = jail.and_then(|jail| read(&jail.unwrap(), 0));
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

// No lock of the sandbox.

async fn vm_lock(service: &NodeManagerService, sandbox_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    NodeManagerService::sandbox_cgroup_family_lock(&service.sandbox_vm_cgroup_locks, sandbox_id)
        .await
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
        held: VolumeSlotHeld::Unspecified.into(),
        volume_id: String::new(),
        attachment_id: String::new(),
        sandbox_id: sandbox_id.to_owned(),
        execution_id: fence.execution_id.clone(),
    }
}

#[test]
fn an_answer_that_says_nothing_of_the_holder_says_not_known() {
    assert_eq!(VolumeSlotHeld::default(), VolumeSlotHeld::Unspecified);
    assert_eq!(
        GetVolumeSlotResponse::default().held(),
        VolumeSlotHeld::Unspecified
    );
}

// An attach holds these while the guest mounts, and the guest asks then.
#[tokio::test]
async fn a_read_behind_every_held_lock_of_the_sandbox_looks_all_the_same() {
    let (service, sandbox_id, fence) = leased_node().await;
    let _claim = service.claim_sandbox_mutation(&sandbox_id).unwrap();
    let _gate = service.lock_sandbox_cgroups(&sandbox_id).await;
    let lock = vm_lock(&service, &sandbox_id).await;
    let _vm = lock.try_lock().unwrap();

    let call = read_slot(&service, &sandbox_id, Some(&fence), 0);
    let answer = tokio::time::timeout(NORMAL_TIME, call).await.unwrap();

    // The call got to the jail, where no hypervisor is registered here.
    assert_eq!(refused(answer), "not-running");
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

// A look that hangs.

/// Well under any wait for a lock of the sandbox, and far over what a call
/// takes that waits for none.
const NORMAL_TIME: Duration = Duration::from_secs(10);

/// A node with one sandbox: its lease and its execution.
async fn leased_node() -> (NodeManagerService, String, ExecutionFence) {
    let service = service_for_unit_tests().await;
    let sandbox_id = SandboxId::new().to_string();
    allocate_test_lease(&service, &sandbox_id);
    let fence = bind_test_execution(&service, &sandbox_id);
    (service, sandbox_id, fence)
}

/// Looks that do not end, as looks at a file system that does not answer.
/// They end when this value is dropped, or one at a time by [`Hung::end_one`].
struct Hung {
    started: Arc<AtomicUsize>,
    ends: mpsc::Sender<()>,
    ended: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Hung {
    fn new() -> Self {
        let (ends, ended) = mpsc::channel();
        Self {
            started: Arc::default(),
            ends,
            ended: Arc::new(Mutex::new(ended)),
        }
    }

    fn look(&self) -> impl FnOnce(u32) -> Result<Look, Status> + Send + 'static {
        let (started, ended) = (self.started.clone(), self.ended.clone());
        move |_user| {
            started.fetch_add(1, Ordering::SeqCst);
            let _ = ended.lock().unwrap().recv();
            Ok(Look::Made(None))
        }
    }

    fn end_one(&self) {
        self.ends.send(()).unwrap();
    }

    /// Starts a read whose look hangs, and returns when `looks` looks run.
    async fn read(
        &self,
        service: &NodeManagerService,
        sandbox_id: &str,
        fence: &ExecutionFence,
        looks: usize,
    ) -> tokio::task::JoinHandle<Result<GetVolumeSlotResponse, Status>> {
        let (service, sandbox_id, fence) = (service.clone(), sandbox_id.to_owned(), fence.clone());
        let look = self.look();
        let call = tokio::spawn(async move {
            service
                .read_volume_slot(sandbox_id, Some(fence), look, || None)
                .await
        });
        let deadline = Instant::now() + NORMAL_TIME;
        while self.started.load(Ordering::SeqCst) < looks {
            assert!(Instant::now() < deadline, "the look did not start");
            tokio::task::yield_now().await;
        }
        call
    }
}

// An allocate waits for the gate, a delete and a release for the claim.
#[tokio::test]
async fn a_look_that_hangs_holds_nothing_of_the_sandbox() {
    let (service, sandbox_id, fence) = leased_node().await;
    let hung = Hung::new();
    let _call = hung.read(&service, &sandbox_id, &fence, 1).await;

    drop(service.claim_sandbox_mutation(&sandbox_id).unwrap());
    let gate = service.lock_sandbox_cgroups(&sandbox_id);
    drop(tokio::time::timeout(NORMAL_TIME, gate).await.unwrap());
    drop(vm_lock(&service, &sandbox_id).await.try_lock().unwrap());
    let artifacts = service.lock_sandbox_artifacts(&sandbox_id);
    drop(
        tokio::time::timeout(NORMAL_TIME, artifacts)
            .await
            .unwrap()
            .unwrap(),
    );
    let typed: SandboxId = sandbox_id.parse().unwrap();
    let devices = service.sandbox_device_stack_lock(&typed).await;
    drop(devices.try_lock().unwrap());
}

/// What a call that ends or changes a sandbox answers.
#[derive(Clone, Copy, Debug)]
enum Ends {
    Delete,
    Kill,
    KillProcess,
    Release,
}

/// A request of a caller with a process of its own, which a delete and a kill
/// pin before they change anything.
fn caller_request<T>(caller: &std::process::Child, message: T) -> Request<T> {
    let mut request = Request::new(message);
    let pid = i32::try_from(caller.id()).unwrap();
    request
        .extensions_mut()
        .insert(PeerIdentity::new(0, 0, Some(pid)));
    request
}

/// The answer of `ends` on a node of its own, with every place for a look hung
/// or with no look, and how often the runtime supervisor was asked to stop.
async fn ended(ends: Ends, look_hangs: bool) -> (String, usize) {
    let (mut service, sandbox_id, fence) = leased_node().await;
    let stops = Arc::new(AtomicUsize::new(0));
    let counted = stops.clone();
    // A delete and a kill end at the stop of the runtime, which this
    // supervisor refuses, so that they touch nothing of the host.
    let refuses = matches!(ends, Ends::Delete | Ends::Kill);
    // In process: a socket under a long test directory has a path too long
    // to bind.
    service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        stop_runtime: Some(Arc::new(move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            if refuses {
                Err(Status::unimplemented("no stop in this test"))
            } else {
                Ok(Default::default())
            }
        })),
        ..SupervisorScript::default()
    });
    let hung = Hung::new();
    let mut calls = Vec::new();
    let hung_looks = if look_hangs { MAX_LOOKS } else { 0 };
    for looks in 1..=hung_looks {
        calls.push(hung.read(&service, &sandbox_id, &fence, looks).await);
    }

    // A handle on the test's own process is refused.
    let mut caller = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .unwrap();

    let answer = async {
        match ends {
            Ends::Delete | Ends::Kill => service
                .cleanup_sandbox(caller_request(
                    &caller,
                    CleanupSandboxRequest {
                        sandbox_id: sandbox_id.clone(),
                        execution_fence: Some(fence.clone()),
                        force: true,
                        keep_filesystem: matches!(ends, Ends::Kill),
                        ..Default::default()
                    },
                ))
                .await
                .map(drop),
            Ends::KillProcess => service
                .stop_process(caller_request(
                    &caller,
                    StopProcessRequest {
                        sandbox_id: sandbox_id.clone(),
                        signal: libc::SIGKILL as u32,
                        execution_fence: Some(fence.clone()),
                        ..Default::default()
                    },
                ))
                .await
                .map(drop),
            Ends::Release => service
                .release(caller_request(
                    &caller,
                    ReleaseRequest {
                        sandbox_id: sandbox_id.clone(),
                        execution_fence: Some(fence.clone()),
                        force: true,
                    },
                ))
                .await
                .map(drop),
        }
    };
    let answer = tokio::time::timeout(NORMAL_TIME, answer)
        .await
        .unwrap_or_else(|_| panic!("{ends:?} waited for the look"));
    caller.kill().unwrap();
    caller.wait().unwrap();
    assert_eq!(hung.started.load(Ordering::SeqCst), hung_looks);
    for call in calls {
        call.abort();
    }
    let answer = match answer {
        Ok(()) => "done".to_owned(),
        Err(status) => format!("{:?}: {}", status.code(), status.message()),
    };
    (answer, stops.load(Ordering::SeqCst))
}

// Each call gets past every lock that it takes: a delete and a kill to the
// stop of the runtime, a kill of the process to the look for the process.
#[rstest::rstest]
#[case::delete(Ends::Delete, "no stop in this test", 1)]
#[case::kill(Ends::Kill, "no stop in this test", 1)]
#[case::kill_process(Ends::KillProcess, "sandbox has no launched process", 0)]
#[case::release(Ends::Release, "done", 1)]
#[tokio::test]
async fn a_look_that_hangs_changes_nothing_of_what_ends_the_sandbox(
    #[case] ends: Ends,
    #[case] answer: &str,
    #[case] stops: usize,
) {
    let without = ended(ends, false).await;
    assert!(without.0.contains(answer), "{without:?}");
    assert_eq!(without.1, stops);

    let with = ended(ends, true).await;

    assert_eq!(with, without);
}

#[tokio::test(start_paused = true)]
async fn a_look_that_does_not_end_is_a_timeout_and_keeps_its_place() {
    let (service, sandbox_id, fence) = leased_node().await;
    let hung = Hung::new();
    let start = tokio::time::Instant::now();

    let call = service.read_volume_slot(sandbox_id, Some(fence), hung.look(), || None);
    let status = call.await.unwrap_err();

    let waited = start.elapsed();
    assert_eq!(cause(&status), "step-timeout");
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert_eq!(CauseClass::of(&status), CauseClass::Unknown);
    assert!(
        waited >= LOOK_LIMIT && waited < LOOK_LIMIT + Duration::from_secs(1),
        "{waited:?}"
    );
    assert_eq!(service.volume_slot_looks.available_permits(), MAX_LOOKS - 1);
}

#[tokio::test]
async fn looks_that_hang_are_never_more_than_the_places_of_the_node() {
    let (service, sandbox_id, fence) = leased_node().await;
    let hung = Hung::new();
    let mut calls = Vec::new();
    for looks in 1..=MAX_LOOKS {
        calls.push(hung.read(&service, &sandbox_id, &fence, looks).await);
    }

    // Each later call answers at once and starts no look.
    let start = Instant::now();
    for _ in 0..50 {
        let call =
            service.read_volume_slot(sandbox_id.clone(), Some(fence.clone()), hung.look(), || {
                Some(SlotAnswer::Empty)
            });
        assert_eq!(call.await.unwrap(), without_the_file(&sandbox_id, &fence));
    }
    assert!(start.elapsed() < LOOK_LIMIT, "{:?}", start.elapsed());
    assert_eq!(hung.started.load(Ordering::SeqCst), MAX_LOOKS);

    // A look that ends frees its place.
    hung.end_one();
    while service.volume_slot_looks.available_permits() == 0 {
        tokio::task::yield_now().await;
    }
    calls.push(
        hung.read(&service, &sandbox_id, &fence, MAX_LOOKS + 1)
            .await,
    );
}

/// The answer of a read whose look shows `shown`, while the node's memory of
/// the slot goes from `before` to `after` in the middle of the look.
async fn read_while_memory_changes(
    before: Option<SlotAnswer>,
    after: Option<SlotAnswer>,
    shown: Option<FileNumbers>,
) -> GetVolumeSlotResponse {
    let (service, sandbox_id, fence) = leased_node().await;
    let memory = Arc::new(Mutex::new(before));
    let changed = memory.clone();
    service
        .read_volume_slot(
            sandbox_id,
            Some(fence),
            move |_user| {
                *changed.lock().unwrap() = after;
                Ok(Look::Made(shown))
            },
            || memory.lock().unwrap().clone(),
        )
        .await
        .unwrap()
}

fn holds(counter: u64, leaving: bool) -> Option<SlotAnswer> {
    Some(SlotAnswer::Held(SlotHolder {
        volume_id: "data".to_owned(),
        counter,
        leaving,
    }))
}

#[rstest::rstest]
#[case::the_node_learns_of_the_sandbox(None, Some(SlotAnswer::Empty))]
#[case::an_attach_keeps_the_slot(Some(SlotAnswer::Empty), Some(SlotAnswer::NotKnown))]
#[case::an_attach_asks_for_its_mount(Some(SlotAnswer::Empty), holds(3, false))]
#[case::a_detach_starts(holds(3, false), holds(5, true))]
#[case::a_detach_ends(holds(5, true), Some(SlotAnswer::Empty))]
#[case::another_command_of_the_same_state(holds(5, true), holds(6, true))]
#[tokio::test]
async fn what_changes_in_the_middle_of_a_look_is_not_known(
    #[case] before: Option<SlotAnswer>,
    #[case] after: Option<SlotAnswer>,
) {
    for shown in [None, Some(ANOTHER_FILE)] {
        let answer = read_while_memory_changes(before.clone(), after.clone(), shown).await;

        assert_eq!(answer.held(), VolumeSlotHeld::Unspecified, "{shown:?}");
        assert_eq!(
            (answer.volume_id.as_str(), answer.attachment_id.as_str()),
            ("", "")
        );
        assert!(answer.file_read);
    }
}

#[tokio::test]
async fn what_stays_over_a_look_is_answered() {
    let empty = Some(SlotAnswer::Empty);
    let answer = read_while_memory_changes(empty.clone(), empty, None).await;
    assert_eq!(answer.held(), VolumeSlotHeld::None);

    let answer = read_while_memory_changes(holds(3, false), holds(3, false), None).await;
    assert_eq!(answer.held(), VolumeSlotHeld::Mountable);
    assert_eq!(answer.volume_id, "data");
}

#[rstest::rstest]
#[case::a_new_execution(false, "stale-fence")]
#[case::the_lease_is_released(true, "")]
#[tokio::test]
async fn a_sandbox_that_ends_in_the_middle_of_a_look_gets_no_answer(
    #[case] released: bool,
    #[case] word: &str,
) {
    let (service, sandbox_id, fence) = leased_node().await;
    let (changed, name) = (service.clone(), sandbox_id.clone());

    let call = service.read_volume_slot(
        sandbox_id,
        Some(fence),
        move |_user| {
            if released {
                changed.pool.release(&name).unwrap();
            } else {
                bind_test_execution(&changed, &name);
            }
            Ok(Look::Made(None))
        },
        || Some(SlotAnswer::Empty),
    );

    let status = call.await.unwrap_err();
    if word.is_empty() {
        assert!(
            matches!(cause(&status).as_str(), "stale-fence" | "not-running"),
            "{status:?}"
        );
    } else {
        assert_eq!(cause(&status), word);
    }
}

#[tokio::test]
async fn a_lease_replaced_in_the_middle_of_a_look_gets_no_answer() {
    // Two slots, so the new lease has a ready one while the old one is dirty.
    let mut service = service_for_unit_tests().await;
    service.pool = crate::slot_pool::NetworkPool::open_in_memory_for_test(
        crate::slot_pool::NetworkPoolConfig::new(2),
    );
    let sandbox_id = SandboxId::new().to_string();
    allocate_test_lease(&service, &sandbox_id);
    let fence = bind_test_execution(&service, &sandbox_id);
    let (changed, name) = (service.clone(), sandbox_id.clone());

    let call = service.read_volume_slot(
        sandbox_id,
        Some(fence),
        move |_user| {
            changed.pool.release(&name).unwrap();
            let taken = changed.pool.claim_allocation(
                &name,
                None,
                Some(crate::slot_pool::NewLeaseMemoryReservation {
                    memory_reservation_mib: 8320,
                }),
            );
            assert!(matches!(
                taken,
                Ok(crate::slot_pool::ClaimedSlotAllocation::Complete(_))
            ));
            Ok(Look::Made(None))
        },
        || Some(SlotAnswer::Empty),
    );

    assert_eq!(cause(&call.await.unwrap_err()), "not-running");
}

#[tokio::test]
async fn a_slot_taken_again_after_its_cleanup_during_a_look_gets_no_answer() {
    // One slot, so the new lease can only be in the slot the look is at.
    let mut service = service_for_unit_tests().await;
    service.pool = crate::slot_pool::NetworkPool::open_in_memory_for_test(
        crate::slot_pool::NetworkPoolConfig::new(1),
    );
    let sandbox_id = SandboxId::new().to_string();
    let first = allocate_test_lease(&service, &sandbox_id);
    let fence = bind_test_execution(&service, &sandbox_id);
    let (changed, name, slot) = (service.clone(), sandbox_id.clone(), first.slot);
    let runtime = tokio::runtime::Handle::current();
    let (taken_again, second) = mpsc::channel();

    let call = service.read_volume_slot(
        sandbox_id,
        Some(fence),
        move |_user| {
            changed.pool.release(&name).unwrap();
            runtime.block_on(changed.pool.reset_released_slot_for_test(slot));
            let taken = changed.pool.claim_allocation(
                &name,
                None,
                Some(crate::slot_pool::NewLeaseMemoryReservation {
                    memory_reservation_mib: 8320,
                }),
            );
            let Ok(crate::slot_pool::ClaimedSlotAllocation::Complete(lease)) = taken else {
                panic!("the cleaned slot was not leased again");
            };
            taken_again.send((lease.slot, lease.generation)).unwrap();
            Ok(Look::Made(None))
        },
        || Some(SlotAnswer::Empty),
    );
    let answer = call.await;

    let (slot, generation) = second.try_recv().unwrap();
    assert_eq!(slot, first.slot);
    assert_ne!(generation, first.generation);
    assert_eq!(cause(&answer.unwrap_err()), "not-running");
}

// What a look holds while it hangs: the hypervisor process, its root, and its
// view of the jail, which has the mounts of the jail in a namespace of its own.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root, or a user namespace that maps this user to root, with a mount namespace of its own"]
fn a_view_held_by_a_look_does_not_stop_the_cleanup_of_the_jail() {
    use nix::mount::{MsFlags, mount};

    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("root");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("slot_0.img"), []).unwrap();
    std::fs::write(root.join("rootfs.ext4"), []).unwrap();
    let input = base.path().join("input");
    std::fs::write(&input, b"input").unwrap();
    mount(
        Some(&input),
        &root.join("rootfs.ext4"),
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    let mut jailed = std::process::Command::new("unshare")
        .args(["--mount", "--propagation", "slave", "sleep", "60"])
        .spawn()
        .unwrap();
    let namespace = |pid: &str| std::fs::read_link(format!("/proc/{pid}/ns/mnt")).unwrap();
    let pid = jailed.id().to_string();
    let deadline = Instant::now() + NORMAL_TIME;
    while namespace(&pid) == namespace("self") {
        assert!(Instant::now() < deadline, "no mount namespace of its own");
        std::thread::sleep(Duration::from_millis(10));
    }
    let process = open_process_root(jailed.id()).unwrap();
    let view = open_jail_root(Path::new(&format!("/proc/{pid}/root{}", root.display()))).unwrap();
    let seen = slot_file(&view, "rootfs.ext4").unwrap();
    assert!(seen.is_some(), "the view has the mount of the jail");

    let actions = cleanup_jail_root(
        root.to_str().unwrap(),
        |path| unmount_if_present(path),
        || Ok(Vec::new()),
    );

    let left = root.exists();
    jailed.kill().unwrap();
    jailed.wait().unwrap();
    drop((process, view));
    let actions = actions.unwrap();
    assert!(!left, "{actions:?}");
    assert!(
        actions
            .iter()
            .any(|action| action.starts_with("Unmounted ")),
        "{actions:?}"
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

// The count of drives is a u8 and every index is below it, so no sandbox has 255.
#[tokio::test]
async fn the_highest_index_of_a_u8_is_no_slot() {
    let service = service_for_unit_tests().await;
    let request = root_request(GetVolumeSlotRequest {
        slot_index: 255,
        ..Default::default()
    });

    let answer = <NodeManagerService as NodeManager>::get_volume_slot(&service, request).await;

    assert_eq!(refused(answer), "no-such-slot");
}

#[tokio::test]
async fn an_index_past_the_drives_the_node_knows_of_is_no_slot() {
    let (service, sandbox_id, fence) = leased_node().await;
    remember(&service, &sandbox_id);

    // No hypervisor is registered here, so a look at a drive the sandbox has
    // ends in "not-running".
    for (slot_index, expected) in [(1, "not-running"), (2, "no-such-slot")] {
        let request = root_request(GetVolumeSlotRequest {
            sandbox_id: sandbox_id.clone(),
            execution_fence: Some(fence.clone()),
            slot_index,
        });

        let answer = service.get_volume_slot(request).await;

        assert_eq!(refused(answer), expected, "slot {slot_index}");
    }

    // With every look taken none is made, and the count still refuses.
    let _taken = service
        .volume_slot_looks
        .try_acquire_many(u32::try_from(MAX_LOOKS).unwrap())
        .unwrap();
    let request = root_request(GetVolumeSlotRequest {
        sandbox_id: sandbox_id.clone(),
        execution_fence: Some(fence.clone()),
        slot_index: 2,
    });
    let answer = service.get_volume_slot(request).await;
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
