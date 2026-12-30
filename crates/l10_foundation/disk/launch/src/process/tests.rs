use std::ffi::OsString;
use std::io;

use super::*;

#[test]
fn a_dead_first_thread_is_not_a_process_that_ended() {
    assert!(!gone_by("Z", 5, false, 5));
    assert!(gone_by("Z", 5, true, 5));
    for state in ["D", "S", "X"] {
        assert!(!gone_by(state, 5, true, 5), "{state}");
    }
    assert!(gone_by("S", 6, true, 5));
    let stat = "7 (a ) b) Z 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 4242 0";
    assert_eq!(state_and_start(stat).unwrap(), ("Z", 4242));
    state_and_start("7 (a) Z 1").unwrap_err();
}

#[test]
fn only_a_list_of_the_first_thread_alone_that_reads_says_so() {
    let list = |threads: &[&str]| {
        let threads: Vec<_> = threads.iter().map(|id| Ok(OsString::from(id))).collect();
        only_leader(threads.into_iter(), 7).unwrap()
    };
    assert!(list(&["7"]));
    assert!(!list(&["7", "8"]));
    assert!(!list(&["8"]));
    assert!(!list(&[]));
    only_leader([Err(io::Error::other("no read"))].into_iter(), 7).unwrap_err();
}

/// `/proc` has no entry 0, while `kill(0, ..)`, which asks after the group of
/// the caller, succeeds: a process that the kernel knows and `/proc` does not
/// show.
#[test]
fn a_process_that_proc_does_not_show_is_not_taken_as_absent() {
    process_started(0).unwrap_err();
    assert_eq!(process_started(i32::MAX).unwrap(), None);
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
            assert!(!process_ended(id, started).unwrap());
        })
        .unwrap();
    ran.join().unwrap();
}
