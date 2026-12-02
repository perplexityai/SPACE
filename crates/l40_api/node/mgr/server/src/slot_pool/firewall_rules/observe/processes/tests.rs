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
