use std::io;

use nix::sys::signal::Signal;
use nix::sys::wait::{WaitPidFlag, WaitStatus, waitpid};

use super::*;

#[test]
fn a_status_is_read_past_the_name() {
    let stat = "7 (a ) b) Z 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 4242 0";
    assert_eq!(state_and_start(stat).unwrap(), ("Z", 4242));
    state_and_start("7 (a) Z 1").unwrap_err();
}

extern "C" fn wait_to_be_killed(_: *mut libc::c_void) -> *mut libc::c_void {
    loop {
        // SAFETY: `pause` takes nothing.
        unsafe { libc::pause() };
    }
}

/// Kills the forked process if a failed assertion left it: it holds the
/// output of the test open.
struct Forked(Pid);

impl Drop for Forked {
    fn drop(&mut self) {
        // An error means it is already reaped, and the number not ours.
        if waitpid(self.0, Some(WaitPidFlag::WNOHANG)) == Ok(WaitStatus::StillAlive) {
            let _ = kill(self.0, Signal::SIGKILL);
            let _ = waitpid(self.0, None);
        }
    }
}

/// A forked process whose first thread exits and whose second one stays.
fn without_its_first_thread() -> i32 {
    // SAFETY: the child starts one thread and ends its first one, and touches
    // no state of the parent.
    match unsafe { libc::fork() } {
        0 => {
            let mut thread = 0;
            // SAFETY: the thread's function takes no data.
            let created = unsafe {
                libc::pthread_create(
                    &raw mut thread,
                    std::ptr::null(),
                    wait_to_be_killed,
                    std::ptr::null_mut(),
                )
            };
            if created == 0 {
                // SAFETY: ends this thread alone, not the process.
                unsafe { libc::syscall(libc::SYS_exit, 0) };
            }
            // SAFETY: `_exit` takes a number only.
            unsafe { libc::_exit(1) }
        }
        pid => {
            assert!(pid > 0, "{}", io::Error::last_os_error());
            pid
        }
    }
}

#[test]
fn a_dead_first_thread_is_not_a_process_that_ended() {
    let pid = without_its_first_thread();
    let forked = Forked(Pid::from_raw(pid));
    let started = loop {
        let stat = read_stat(pid).unwrap();
        let (state, started) = state_and_start(&stat).unwrap();
        if state == "Z" {
            break started;
        }
        std::thread::yield_now();
    };
    assert!(!process_ended(pid, started).unwrap());
    assert!(process_ended(pid, started + 1).unwrap());

    kill(forked.0, Signal::SIGKILL).unwrap();
    // Not reaped yet: the threads are gone and the number is still taken.
    while !process_ended(pid, started).unwrap() {
        std::thread::yield_now();
    }
    waitpid(forked.0, None).unwrap();
    assert!(process_ended(pid, started).unwrap());
}

/// `/proc` has no entry 0, while `kill(0, ..)`, which asks after the group of
/// the caller, succeeds: a process that the kernel knows and `/proc` does not
/// show.
#[test]
fn a_process_that_proc_does_not_show_is_not_taken_as_absent() {
    process_started(0).unwrap_err();
    assert_eq!(process_started(i32::MAX).unwrap(), None);
}

/// A `/proc` that hides processes needs a mount of its own, so the failed
/// read is made by hand; the kernel is asked about real numbers.
#[test]
fn a_hidden_live_process_is_not_taken_as_absent() {
    let hidden = || Err(io::Error::from(io::ErrorKind::NotFound));
    let own = i32::try_from(std::process::id()).unwrap();
    absent::<u64>(hidden(), own).unwrap_err();
    assert_eq!(absent::<u64>(hidden(), i32::MAX).unwrap(), None);
}

/// The kernel cuts a name at 15 bytes, here in the middle of a character.
#[test]
fn a_name_that_is_cut_in_a_character_is_read_past() {
    let ran = std::thread::Builder::new()
        .name("abcdefghijklmn\u{e9}".to_owned())
        .spawn(|| {
            // A thread's own id reads as a process does.
            let thread = std::fs::read_link("/proc/thread-self").unwrap();
            let id = thread
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            let started = process_started(id).unwrap().unwrap();
            // A thread is not a process that this can answer for, but a
            // start that is not its own still says the recorded one is gone.
            process_ended(id, started).unwrap_err();
            assert!(process_ended(id, started + 1).unwrap());
        })
        .unwrap();
    ran.join().unwrap();
}
