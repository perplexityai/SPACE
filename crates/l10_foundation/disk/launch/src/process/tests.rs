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
