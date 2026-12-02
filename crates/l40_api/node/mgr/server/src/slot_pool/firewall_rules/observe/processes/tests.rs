use super::*;

// Catches a census that takes a userspace process for a kernel thread, whose
// namespaces and descriptors go unread, or that misparses a command name with
// spaces or parentheses. The lines are as Linux 6.12 prints them.
#[test]
fn only_the_kernel_thread_flag_marks_a_kernel_thread() {
    let kthreadd = "2 (kthreadd) S 0 0 0 0 -1 2129984 0 0 0 0 0 0 0 0 20 0 1 0 1 0 0";
    let disguised = "41 (x) S 0 0 0 0 -1 2129984 (y) S 1 41 41 0 -1 4194560 0 0 0 0 0 0";
    for (stat, kernel) in [(kthreadd, true), (disguised, false)] {
        assert_eq!(kernel_thread(stat).unwrap(), kernel, "{stat}");
    }
    kernel_thread("41 (x").unwrap_err();
}

// Catches a census that misses a loaded macvtap or ipvtap driver, whose taps
// it can't follow, or takes a block device's major for one.
#[test]
fn tap_drivers_are_found_among_the_character_devices() {
    let devices = "Character devices:\n  1 mem\n 10 misc\n236 macvtap\n237 ipvtap\n\n\
                   Block devices:\n238 macvtap\n259 blkext\n";
    assert_eq!(tap_majors(devices).unwrap(), [236, 237]);
    assert_eq!(
        tap_majors("Character devices:\n  1 mem\n").unwrap(),
        [] as [u32; 0]
    );
    tap_majors("Block devices:\n259 blkext\n").unwrap_err();
}
