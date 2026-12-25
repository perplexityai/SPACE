//! The capability functions on threads that hold `CAP_SYS_ADMIN`.
//!
//! Each test runs itself again in a child process that holds the capability:
//! directly when the test thread has it, otherwise inside a new user
//! namespace. A test fails, and never skips, when no such child can be made.
//! The expected values are read from `/proc/thread-self/status`, and the
//! operation that needs the capability is `unshare(CLONE_NEWUTS)`.
#![cfg(target_os = "linux")]

use std::os::unix::process::CommandExt;
use std::process::{Command, Output};
use std::sync::mpsc;
use std::{env, fs, io, thread};

use pplx_space_ublk_transport::linux_cap::{
    CAP_SYS_ADMIN, clear_ambient_capabilities, configure_current_process_capabilities,
    drop_effective_capability_for_current_thread, has_effective_capabilities,
};

const CHILD_MARKER: &str = "PPLX_SPACE_UBLK_TRANSPORT_CAPABILITY_CHILD";
const SYS_ADMIN: u64 = 1 << CAP_SYS_ADMIN;
/// `#define CAP_WAKE_ALARM 35` in the kernel's `include/uapi/linux/capability.h`:
/// a capability of the second word of each set. It lets a thread set a timer
/// that wakes the system; no test sets one, so to hold it changes nothing.
const CAP_WAKE_ALARM: i32 = 35;
const WAKE_ALARM: u64 = 1 << CAP_WAKE_ALARM;

/// The five capability sets of the calling thread, parsed here and not by the crate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ThreadCaps {
    inheritable: u64,
    permitted: u64,
    effective: u64,
    bounding: u64,
    ambient: u64,
}

fn thread_caps() -> io::Result<ThreadCaps> {
    let status = fs::read_to_string("/proc/thread-self/status")?;
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())
            .ok_or_else(|| io::Error::other(format!("no usable {name} line")))
    };
    Ok(ThreadCaps {
        inheritable: field("CapInh:")?,
        permitted: field("CapPrm:")?,
        effective: field("CapEff:")?,
        bounding: field("CapBnd:")?,
        ambient: field("CapAmb:")?,
    })
}

/// The operation that needs `CAP_SYS_ADMIN`: a new UTS namespace for the calling thread.
fn unshare_uts() -> io::Result<()> {
    // SAFETY: unshare takes one flag word and no pointer.
    if unsafe { libc::unshare(libc::CLONE_NEWUTS) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn mask_of(capabilities: &[i32]) -> u64 {
    capabilities
        .iter()
        .fold(0, |mask, capability| mask | (1 << capability))
}

/// The child is made directly only when the test thread holds every one of
/// `capabilities`: a thread that lacks one cannot give it to a child.
fn run_child(test: &str, capabilities: &'static [i32]) -> io::Result<Output> {
    let wanted = mask_of(capabilities);
    let needs_user_namespace = thread_caps()?.effective & wanted != wanted;
    let enter = move || {
        // SAFETY: unshare takes one flag word and no pointer.
        if needs_user_namespace && unsafe { libc::unshare(libc::CLONE_NEWUSER) } != 0 {
            return Err(io::Error::last_os_error());
        }
        configure_current_process_capabilities(capabilities)
    };
    let mut command = Command::new(env::current_exe()?);
    command
        .args([test, "--exact", "--nocapture"])
        .env(CHILD_MARKER, "1");
    // SAFETY: the closure runs in the forked child before exec. It makes
    // system calls only (unshare, prctl, capset): no allocation and no lock.
    unsafe { command.pre_exec(enter) };
    command.output()
}

fn in_child_with_capability(test: &str) -> bool {
    in_child_with_capabilities(test, &[CAP_SYS_ADMIN])
}

/// True in the child. In the parent: runs `test` in a child that holds
/// `capabilities` and fails unless the child ran that one test and passed.
fn in_child_with_capabilities(test: &str, capabilities: &'static [i32]) -> bool {
    if env::var_os(CHILD_MARKER).is_some() {
        return true;
    }
    let (passed, report) = match run_child(test, capabilities) {
        Ok(output) => {
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            let passed = output.status.success()
                && stdout.contains("test result: ok. 1 passed; 0 failed; 0 ignored;");
            (
                passed,
                format!(
                    "{}\n--- child stdout\n{stdout}\n--- child stderr\n{stderr}",
                    output.status
                ),
            )
        }
        Err(error) => (
            false,
            format!("the child did not start (user namespace or capset refused?): {error}"),
        ),
    };
    assert!(
        passed,
        "{test}: no passing run in a child that holds capabilities {capabilities:?}: {report}"
    );
    false
}

fn held() -> ThreadCaps {
    held_all(&[CAP_SYS_ADMIN])
}

/// The sets of the test thread in the child, after a check that the child holds `capabilities`.
fn held_all(capabilities: &[i32]) -> ThreadCaps {
    let wanted = mask_of(capabilities);
    let caps = thread_caps().expect("the capability sets of the test thread");
    assert_eq!(
        (
            caps.effective & wanted,
            caps.permitted & wanted,
            caps.inheritable,
            caps.ambient
        ),
        (wanted, wanted, wanted, wanted),
        "the child does not hold capabilities {capabilities:?} as configured before exec: {caps:x?}"
    );
    assert_eq!(has_effective_capabilities(capabilities).ok(), Some(true));
    caps
}

#[test]
fn drop_takes_the_capability_from_the_effective_set_of_the_calling_thread_only() {
    if !in_child_with_capability(
        "drop_takes_the_capability_from_the_effective_set_of_the_calling_thread_only",
    ) {
        return;
    }
    let before = held();
    let (dropped, wait_for_drop) = mpsc::channel();
    let (release, wait_for_release) = mpsc::channel::<()>();
    thread::scope(move |scope| {
        scope.spawn(move || {
            assert_eq!(thread_caps().unwrap(), before);
            drop_effective_capability_for_current_thread(CAP_SYS_ADMIN).unwrap();
            let after = ThreadCaps {
                effective: before.effective & !SYS_ADMIN,
                ..before
            };
            assert_eq!(thread_caps().unwrap(), after);
            assert_eq!(unshare_uts().unwrap_err().raw_os_error(), Some(libc::EPERM));
            dropped.send(()).unwrap();
            // Stay alive without the capability while the other thread checks its own.
            wait_for_release.recv().unwrap();
        });
        wait_for_drop
            .recv()
            .expect("the dropping thread failed before its drop was checked");
        assert_eq!(thread_caps().unwrap(), before);
        unshare_uts().expect("a thread that did not drop the capability can still use it");
        release.send(()).unwrap();
    });
}

#[test]
fn a_dropped_capability_is_raised_again_by_capset() {
    if !in_child_with_capability("a_dropped_capability_is_raised_again_by_capset") {
        return;
    }
    let before = held();
    drop_effective_capability_for_current_thread(CAP_SYS_ADMIN).unwrap();
    assert_eq!(
        thread_caps().unwrap().effective,
        before.effective & !SYS_ADMIN
    );
    assert_eq!(unshare_uts().unwrap_err().raw_os_error(), Some(libc::EPERM));
    // The capset call of this function asks for the capability in all three sets.
    configure_current_process_capabilities(&[CAP_SYS_ADMIN]).unwrap();
    let raised = ThreadCaps {
        inheritable: SYS_ADMIN,
        permitted: SYS_ADMIN,
        effective: SYS_ADMIN,
        ambient: SYS_ADMIN,
        ..before
    };
    assert_eq!(thread_caps().unwrap(), raised);
    unshare_uts().expect("the capability is effective again");
}

#[test]
fn a_refused_request_changes_nothing_and_a_request_reaches_the_calling_thread_only() {
    if !in_child_with_capability(
        "a_refused_request_changes_nothing_and_a_request_reaches_the_calling_thread_only",
    ) {
        return;
    }
    let before = held();
    let refused = configure_current_process_capabilities(&[CAP_SYS_ADMIN, 64]);
    assert_eq!(refused.unwrap_err().raw_os_error(), Some(libc::EINVAL));
    assert_eq!(thread_caps().unwrap(), before);

    let emptied = thread::spawn(|| {
        configure_current_process_capabilities(&[]).unwrap();
        thread_caps().unwrap()
    });
    let empty = ThreadCaps {
        inheritable: 0,
        permitted: 0,
        effective: 0,
        ambient: 0,
        ..before
    };
    assert_eq!(emptied.join().unwrap(), empty);
    assert_eq!(thread_caps().unwrap(), before);

    clear_ambient_capabilities().unwrap();
    assert_eq!(
        thread_caps().unwrap(),
        ThreadCaps {
            ambient: 0,
            ..before
        }
    );
}

/// `CAP_SYS_ADMIN` is in the first word of each set and `CAP_WAKE_ALARM` in
/// the second. Each drop runs on its own thread, which starts with the sets
/// of this one, and all five sets are compared, so that a drop that takes
/// another bit, or none, fails.
#[test]
fn a_drop_takes_one_capability_from_either_word_of_the_effective_set() {
    const BOTH: &[i32] = &[CAP_SYS_ADMIN, CAP_WAKE_ALARM];
    if !in_child_with_capabilities(
        "a_drop_takes_one_capability_from_either_word_of_the_effective_set",
        BOTH,
    ) {
        return;
    }
    let before = held_all(BOTH);
    for (capability, bit) in [(CAP_SYS_ADMIN, SYS_ADMIN), (CAP_WAKE_ALARM, WAKE_ALARM)] {
        let after = thread::spawn(move || {
            assert_eq!(thread_caps().unwrap(), before);
            drop_effective_capability_for_current_thread(capability).unwrap();
            let uts = unshare_uts().map_err(|error| error.raw_os_error());
            (thread_caps().unwrap(), uts)
        })
        .join()
        .unwrap();
        let sets = ThreadCaps {
            effective: before.effective & !bit,
            ..before
        };
        // The UTS namespace needs `CAP_SYS_ADMIN`, which only the first drop takes.
        let uts = if capability == CAP_SYS_ADMIN {
            Err(Some(libc::EPERM))
        } else {
            Ok(())
        };
        assert_eq!(
            after,
            (sets, uts),
            "after the drop of capability {capability}"
        );
    }
    assert_eq!(thread_caps().unwrap(), before);
}
