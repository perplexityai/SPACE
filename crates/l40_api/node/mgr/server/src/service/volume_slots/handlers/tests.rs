use std::io::{Read as _, Write as _};
use std::process::{Child, Command, Stdio};

use pplx_space_node_runtime_core::volume_slot::volumes::{SlotAnswer, SlotHolder};

use super::super::FileIdentity;
use super::super::tests::{NAMED, service_with_two_leases};
use super::*;
use crate::service::tests::service_tests::{allocate_test_lease, service_for_unit_tests};

/// A live child process of the test, with a program file of a chosen name.
/// It is ended and reaped when this is dropped, also by a panic.
struct Program {
    child: Child,
    _directory: tempfile::TempDir,
}

impl Program {
    /// Starts a copy of `cat` that has the file name `name`.
    ///
    /// The child gives one byte back before this returns, which only the
    /// copy does: the child runs the copy by then. After that it waits for
    /// its input, and the test holds the other end. A host where the copy
    /// cannot be made or started fails the test, with the reason.
    fn start(name: &str) -> Self {
        let directory = tempfile::tempdir().expect("no directory for the copy of the program");
        let copy = directory.path().join(name);
        // A child makes the copy: no file runs while a process of this test has it open to write.
        let copied = Command::new("cp")
            .arg("/bin/cat")
            .arg(&copy)
            .status()
            .expect("`cp` did not start, so there is no copy of /bin/cat");
        assert!(
            copied.success(),
            "`cp` made no copy of /bin/cat at {}: {copied}",
            copy.display()
        );
        let child = Command::new(&copy)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("no start of the copy {}: {error}", copy.display()));
        let mut program = Self {
            child,
            _directory: directory,
        };
        let input = program.child.stdin.as_mut().unwrap();
        input
            .write_all(b"x")
            .expect("the copy of /bin/cat took no byte");
        let mut back = [0];
        let output = program.child.stdout.as_mut().unwrap();
        output
            .read_exact(&mut back)
            .expect("the copy of /bin/cat gave no byte back");
        assert_eq!(back, *b"x");
        program
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Ends the child and takes its exit status.
    fn end(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The hypervisor process of a sandbox with the user `user`. No call of
/// these tests but `registered` reads the sandbox's identifier.
fn hypervisor_of(user: u32) -> HypervisorProcess<'static> {
    HypervisorProcess {
        sandbox_id: "",
        user,
    }
}

/// The user of this test, when its group has the same number, as the user
/// of a sandbox has. Without that no process of this test is a sandbox's.
fn user_with_a_group_of_its_number(test: &str) -> Option<u32> {
    let uid = nix::unistd::getuid().as_raw();
    let gid = nix::unistd::getgid().as_raw();
    if uid != gid {
        println!("SKIPPED: {test}: the runner's uid {uid} is not its gid {gid}, NOT RUN");
        return None;
    }
    Some(uid)
}

/// The cause word of a refusal, or nothing for an error that is no refusal.
#[track_caller]
fn refused<T>(answer: Result<T, Status>) -> Option<&'static str> {
    match answer {
        Ok(_) => panic!("the call was not refused"),
        Err(status) => Refusal::of(&status).map(Refusal::as_str),
    }
}

#[test]
fn a_firecracker_of_the_sandbox_user_is_pinned() {
    let test = "a_firecracker_of_the_sandbox_user_is_pinned";
    let Some(user) = user_with_a_group_of_its_number(test) else {
        return;
    };
    let child = Program::start("firecracker");

    let pin = hypervisor_of(user)
        .pin(child.pid())
        .expect("the firecracker of the sandbox's user is the hypervisor");

    assert_eq!(pin.pid(), child.pid());
}

#[test]
fn another_program_of_the_sandbox_user_is_not_the_hypervisor() {
    let test = "another_program_of_the_sandbox_user_is_not_the_hypervisor";
    let Some(user) = user_with_a_group_of_its_number(test) else {
        return;
    };
    let child = Program::start("another-program");

    let answer = hypervisor_of(user).pin(child.pid());

    assert_eq!(refused(answer), Some("not-running"));
}

#[test]
fn a_firecracker_of_another_user_is_not_the_hypervisor() {
    let child = Program::start("firecracker");
    let another_user = nix::unistd::getuid().as_raw() + 1;

    let answer = hypervisor_of(another_user).pin(child.pid());

    assert_eq!(refused(answer), Some("not-running"));
}

#[test]
fn the_pinned_process_runs_until_it_has_ended() {
    let mut child = Program::start("firecracker");
    let process = hypervisor_of(0);
    let pin = ProcessHandle::open(child.pid()).unwrap();

    assert!(process.runs(&pin).unwrap());

    // The child has ended and its exit status is taken: no process has its
    // number now, and the pin is all that is left of it.
    child.end();
    assert!(!process.runs(&pin).unwrap());
}

#[test]
fn a_sandbox_without_a_registered_hypervisor_is_not_running() {
    // An identifier that no sandbox has. This holds the refusal only: that
    // the number of a running sandbox is the registered one is not held
    // here.
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new().to_string();
    let process = HypervisorProcess {
        sandbox_id: &sandbox_id,
        user: 0,
    };

    assert_eq!(refused(process.registered()), Some("not-running"));
}

#[test]
fn the_answer_shows_each_number_of_the_file_in_its_own_field() {
    let shown = shown_file(FileNumbers {
        identity: FileIdentity {
            device: 7,
            inode: 11,
        },
        size: 13,
    });

    assert_eq!(shown.device, 7);
    assert_eq!(shown.inode, 11);
    assert_eq!(shown.size_bytes, 13);
}

const NUMBERS: FileNumbers = FileNumbers {
    identity: FileIdentity {
        device: 3,
        inode: 5,
    },
    size: 4096,
};

fn answer(look: Look, memory: Option<SlotAnswer>) -> GetVolumeSlotResponse {
    slot_answer(
        "sandbox-a".to_owned(),
        "execution-b".to_owned(),
        look,
        memory,
    )
}

fn holder(leaving: bool) -> Option<SlotAnswer> {
    Some(SlotAnswer::Held(SlotHolder {
        volume_id: "vol-1".to_owned(),
        counter: 7,
        leaving,
    }))
}

fn held(look: Look, memory: Option<SlotAnswer>) -> (VolumeSlotHeld, String, String) {
    let answer = answer(look, memory);
    (answer.held(), answer.volume_id, answer.attachment_id)
}

#[test]
fn a_slot_is_empty_only_when_the_look_shows_the_placeholder_and_no_volume_is_held() {
    let empty = (VolumeSlotHeld::None, String::new(), String::new());
    let not_known = (VolumeSlotHeld::Unspecified, String::new(), String::new());
    // No memory is the node manager after its restart.
    for memory in [None, Some(SlotAnswer::Empty)] {
        assert_eq!(held(Look::Made(None), memory.clone()), empty, "{memory:?}");
        assert_eq!(held(Look::NotMade, memory.clone()), not_known, "{memory:?}");
        assert_eq!(
            held(Look::Made(Some(NUMBERS)), memory.clone()),
            not_known,
            "{memory:?}"
        );
    }
    // A slot that is kept for a volume is not empty, whatever it shows.
    for look in [Look::NotMade, Look::Made(None), Look::Made(Some(NUMBERS))] {
        assert_eq!(held(look, Some(SlotAnswer::NotKnown)), not_known);
    }
}

#[test]
fn a_held_volume_is_mountable_or_leaving_by_the_last_call_to_the_guest() {
    let volume = || "vol-1".to_owned();
    for look in [Look::NotMade, Look::Made(None), Look::Made(Some(NUMBERS))] {
        assert_eq!(
            held(look, holder(false)),
            (VolumeSlotHeld::Mountable, volume(), String::new())
        );
        assert_eq!(
            held(look, holder(true)),
            (VolumeSlotHeld::Leaving, volume(), String::new())
        );
    }
}

#[test]
fn every_answer_names_its_sandbox_and_execution_and_says_whether_the_jail_was_looked_at() {
    for (look, file_read, bound) in [
        (Look::NotMade, false, None),
        (Look::Made(None), true, None),
        (Look::Made(Some(NUMBERS)), true, Some(shown_file(NUMBERS))),
    ] {
        let answer = answer(look, None);

        assert_eq!(answer.sandbox_id, "sandbox-a");
        assert_eq!(answer.execution_id, "execution-b");
        assert_eq!((answer.file_read, answer.bound), (file_read, bound));
    }
}

// The lease that a call works for.

#[tokio::test]
async fn the_lease_under_the_identifier_of_the_request_is_the_lease_of_the_call() {
    let service = service_for_unit_tests().await;
    let stored = allocate_test_lease(&service, NAMED);

    let lease = service.slot_lease(NAMED).unwrap();

    assert_eq!(lease.sandbox_id, NAMED);
    assert_eq!(lease.slot, stored.slot);
    assert_eq!(lease.sandbox_uid, stored.sandbox_uid);
}

#[tokio::test]
async fn a_calls_user_and_group_are_the_number_of_the_lease() {
    let service = service_for_unit_tests().await;
    let lease = allocate_test_lease(&service, NAMED);

    let (user, group) = user_and_group(&lease);

    assert_eq!((user, group), (lease.sandbox_uid, lease.sandbox_uid));
    // 0 is root.
    assert_ne!(user, 0);
    assert_ne!(group, 0);
}

#[tokio::test]
async fn a_lease_under_a_longer_identifier_is_not_the_lease_of_the_call() {
    let service = service_for_unit_tests().await;
    allocate_test_lease(&service, &format!("{NAMED}0"));

    let answer = service.slot_lease(NAMED);

    assert_eq!(refused(answer), Some("not-running"));
}

#[tokio::test]
async fn a_lease_under_the_identifier_in_another_case_is_not_the_lease_of_the_call() {
    let service = service_for_unit_tests().await;
    let upper = NAMED.to_uppercase();
    assert_ne!(upper, NAMED);
    allocate_test_lease(&service, &upper);

    let answer = service.slot_lease(NAMED);

    assert_eq!(refused(answer), Some("not-running"));
}

#[tokio::test]
async fn a_lease_under_the_identifier_and_a_space_is_not_the_lease_of_the_call() {
    let service = service_for_unit_tests().await;
    let other = format!("{NAMED} ");
    let stored = allocate_test_lease(&service, &other);
    assert_eq!(stored.sandbox_id, other);
    let before = service.pool.get_record(&other).unwrap();

    let answer = service.slot_lease(NAMED);

    assert_eq!(refused(answer), Some("not-running"));
    let after = service.pool.get_record(&other).unwrap();
    assert!(before.is_some(), "the lease is stored");
    assert_eq!(format!("{after:?}"), format!("{before:?}"));
}

#[tokio::test]
async fn each_of_two_leases_is_the_lease_of_the_call_for_its_own_identifier() {
    let (service, first, second) = service_with_two_leases().await;
    let records = || {
        [&first, &second]
            .map(|lease| format!("{:?}", service.pool.get_record(&lease.sandbox_id).unwrap()))
    };
    let before = records();

    let leases = [&first, &second].map(|stored| {
        let lease = service.slot_lease(&stored.sandbox_id).ok();
        lease.map(|lease| (lease.sandbox_id, lease.slot))
    });

    assert_eq!(
        leases,
        [
            Some((NAMED.to_owned(), first.slot)),
            Some((format!("{NAMED}0"), second.slot))
        ]
    );
    assert_eq!(records(), before);
}

#[tokio::test]
async fn a_look_whose_thread_ends_without_an_answer_did_not_finish() {
    let service = service_for_unit_tests().await;

    // `resume_unwind` ends the thread without the panic hook: nothing is printed.
    let looked = service
        .bounded_look(|| std::panic::resume_unwind(Box::new(())))
        .await;

    let Err(status) = looked else {
        panic!("a thread that gave no answer was taken for a look");
    };
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(status.message(), "the look at a disk slot did not finish");
}
