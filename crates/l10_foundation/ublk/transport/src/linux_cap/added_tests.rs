//! Tests added to the ported file. None needs a capability: each expected
//! value comes from text the test wrote, from the status of its own thread or,
//! in `failed_calls`, from a filter the test put on a thread of its own.

use std::thread;

use super::*;

const OUTSIDE_RANGE: [i32; 4] = [i32::MIN, -1, 64, i32::MAX];

fn sets(inheritable: u64, permitted: u64, effective: u64) -> CapabilitySets {
    // The bounding and ambient lines hold every bit, so a read of the wrong
    // line shows as a capability that the three sets do not have.
    CapabilitySets::from_proc_status(&format!(
        "Name:\tx\nCapInh:\t{inheritable:016x}\nCapPrm:\t{permitted:016x}\nCapEff:\t{effective:016x}\n\
         CapBnd:\tffffffffffffffff\nCapAmb:\tffffffffffffffff\n"
    ))
    .unwrap()
}

/// One capability set of the calling thread, parsed here and not by the crate.
fn status_field(path: &str, name: &str) -> u64 {
    let status = fs::read_to_string(path).unwrap();
    let value = status
        .lines()
        .find_map(|line| line.strip_prefix(name))
        .unwrap();
    u64::from_str_radix(value.trim(), 16).unwrap()
}

fn errno<T: std::fmt::Debug>(result: io::Result<T>) -> Option<i32> {
    result.unwrap_err().raw_os_error()
}

#[test]
fn each_set_is_read_from_its_own_line() {
    let (inh, prm, eff) = (1 << 12, 1 << 21, 1 << 5);
    let distinct = sets(inh, prm, eff);
    assert_eq!(
        distinct,
        CapabilitySets {
            inheritable: inh,
            permitted: prm,
            effective: eff
        }
    );
    for capability in 0..64 {
        assert_eq!(distinct.effective(capability).unwrap(), capability == 5);
        assert!(!distinct.is_delegable(capability).unwrap());
    }
    assert!(sets(0, 0, 1 << 63).effective(63).unwrap());
    assert!(sets(0, 0, 1).effective(0).unwrap());
}

#[test]
fn a_capability_is_delegable_only_when_all_three_sets_hold_it() {
    let bit = 1 << CAP_SYS_ADMIN;
    assert!(sets(bit, bit, bit).is_delegable(CAP_SYS_ADMIN).unwrap());
    for lacking in [sets(0, bit, bit), sets(bit, 0, bit), sets(bit, bit, 0)] {
        assert!(
            !lacking.is_delegable(CAP_SYS_ADMIN).unwrap(),
            "{lacking:x?}"
        );
    }
    assert!(!sets(bit, bit, bit).is_delegable(CAP_NET_ADMIN).unwrap());
}

#[test]
fn a_missing_or_malformed_set_line_is_an_error() {
    let lines = ["CapInh:\t01\n", "CapPrm:\t02\n", "CapEff:\t04\n"];
    CapabilitySets::from_proc_status(&lines.concat()).unwrap();
    for name in ["CapInh:", "CapPrm:", "CapEff:"] {
        let missing: String = lines
            .iter()
            .filter(|line| !line.starts_with(name))
            .copied()
            .collect();
        let malformed = lines
            .concat()
            .replace(&format!("{name}\t0"), &format!("{name}\tg"));
        for status in [missing, malformed] {
            let error = CapabilitySets::from_proc_status(&status).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{status:?}");
        }
    }
}

#[test]
fn numbers_outside_0_to_63_are_refused() {
    let all = sets(u64::MAX, u64::MAX, u64::MAX);
    for capability in OUTSIDE_RANGE {
        assert_eq!(errno(all.effective(capability)), Some(libc::EINVAL));
        assert_eq!(errno(all.is_delegable(capability)), Some(libc::EINVAL));
        assert_eq!(
            errno(has_effective_capabilities(&[capability])),
            Some(libc::EINVAL)
        );
        assert_eq!(
            errno(capability_masks(&[0, capability])),
            Some(libc::EINVAL)
        );
        assert_eq!(
            errno(set_capability_sets(&[capability])),
            Some(libc::EINVAL)
        );
        assert_eq!(
            errno(raise_ambient_capability(capability)),
            Some(libc::EINVAL)
        );
        assert_eq!(
            errno(drop_effective_capability_for_current_thread(capability)),
            Some(libc::EINVAL)
        );
        assert_eq!(
            errno(configure_current_process_capabilities(&[capability])),
            Some(libc::EINVAL)
        );
    }
}

#[test]
fn masks_hold_each_capability_once_in_the_word_it_belongs_to() {
    assert_eq!(capability_masks(&[]).unwrap(), [0, 0]);
    assert_eq!(
        capability_masks(&[21, 12, 21]).unwrap(),
        [(1 << 21) | (1 << 12), 0]
    );
    assert_eq!(capability_masks(&[40]).unwrap(), [0, 1 << 8]);
}

#[test]
fn queries_of_the_process_agree_with_proc_self_status() {
    let expected = CapabilitySets {
        inheritable: status_field("/proc/self/status", "CapInh:"),
        permitted: status_field("/proc/self/status", "CapPrm:"),
        effective: status_field("/proc/self/status", "CapEff:"),
    };
    assert_eq!(CapabilitySets::current().unwrap(), expected);
    assert!(has_effective_capabilities(&[]).unwrap());
    for capability in 0..64 {
        let held = expected.effective >> capability & 1 == 1;
        assert_eq!(has_effective_capabilities(&[capability]).unwrap(), held);
        // Capability 63 does not exist, so a list that ends with it is never held.
        assert!(!has_effective_capabilities(&[capability, 63]).unwrap());
        assert!(!has_effective_capabilities(&[63, capability]).unwrap());
    }
}

/// Holds for any user and any bounding set: the thread first empties its own
/// sets, which Linux always allows, and every refusal after that follows from
/// the empty permitted set that the thread reads back.
#[test]
fn a_thread_with_empty_sets_cannot_take_a_capability() {
    let own = |name| status_field("/proc/thread-self/status", name);
    thread::spawn(move || {
        configure_current_process_capabilities(&[]).unwrap();
        let empty = [0; 4];
        let read = || {
            [
                own("CapInh:"),
                own("CapPrm:"),
                own("CapEff:"),
                own("CapAmb:"),
            ]
        };
        assert_eq!(read(), empty);
        clear_ambient_capabilities().unwrap();
        drop_effective_capability_for_current_thread(CAP_SYS_ADMIN).unwrap();
        assert_eq!(
            errno(set_capability_sets(&[CAP_SYS_ADMIN])),
            Some(libc::EPERM)
        );
        assert_eq!(
            errno(raise_ambient_capability(CAP_SYS_ADMIN)),
            Some(libc::EPERM)
        );
        assert_eq!(
            errno(configure_current_process_capabilities(&[CAP_SYS_ADMIN])),
            Some(libc::EPERM)
        );
        assert_eq!(read(), empty);
    })
    .join()
    .unwrap();
}

/// The tests of this module run the error arms that follow a failed system
/// call. A seccomp filter makes the call fail: the kernel answers the named
/// call with the given errno and lets every other call pass. A filter binds
/// the thread that installs it, so each test installs it on a thread of its
/// own, and the other threads of the test process stay as they were.
/// x86_64 only: the filter names that architecture and its call numbers.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod failed_calls {
    use super::*;

    // Classic BPF instruction codes, the architecture word and the offsets of
    // `struct seccomp_data`, as the kernel's uapi headers define them.
    const LOAD_WORD: u16 = 0x20; // BPF_LD | BPF_W | BPF_ABS
    const JUMP_IF_EQUAL: u16 = 0x15; // BPF_JMP | BPF_JEQ | BPF_K
    const RETURN: u16 = 0x06; // BPF_RET | BPF_K
    const AUDIT_ARCH_X86_64: u32 = 0xC000_003E;
    const OFFSET_NR: u32 = 0;
    const OFFSET_ARCH: u32 = 4;
    const OFFSET_ARGS: u32 = 16;
    const NO: libc::c_ulong = 0;
    const YES: libc::c_ulong = 1;

    /// (call number, its first arguments, errno): that call fails with it.
    /// With `NOT_RUN_AND_ANSWERED_0` in the place of the errno, the kernel
    /// does not run the call and answers 0, so the caller takes it as done.
    type Fail = (libc::c_long, &'static [libc::c_int], libc::c_int);
    const NOT_RUN_AND_ANSWERED_0: libc::c_int = 0;
    const AMBIENT_CLEAR: &[libc::c_int] = &[libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_CLEAR_ALL];
    const AMBIENT_RAISE: &[libc::c_int] = &[libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_RAISE];

    fn word<T>(value: T) -> u32
    where
        u32: TryFrom<T>,
        <u32 as TryFrom<T>>::Error: std::fmt::Debug,
    {
        u32::try_from(value).unwrap()
    }

    /// One instruction. A jump goes `if_equal` or `if_not` instructions on.
    fn step(code: u16, if_equal: u8, if_not: usize, k: u32) -> libc::sock_filter {
        libc::sock_filter {
            code,
            jt: if_equal,
            jf: u8::try_from(if_not).unwrap(),
            k,
        }
    }

    fn program(rules: &[Fail]) -> Vec<libc::sock_filter> {
        // A call of another architecture has other numbers: it passes.
        let mut program = vec![
            step(LOAD_WORD, 0, 0, OFFSET_ARCH),
            step(JUMP_IF_EQUAL, 1, 0, AUDIT_ARCH_X86_64),
            step(RETURN, 0, 0, libc::SECCOMP_RET_ALLOW),
        ];
        for (nr, args, errno) in rules {
            // A comparison that does not hold jumps over the rest of the rule.
            let mut rest = 2 * args.len() + 1;
            program.push(step(LOAD_WORD, 0, 0, OFFSET_NR));
            program.push(step(JUMP_IF_EQUAL, 0, rest, word(*nr)));
            for (index, arg) in args.iter().enumerate() {
                rest -= 2;
                // The low word of the argument: x86_64 is little-endian.
                program.push(step(LOAD_WORD, 0, 0, OFFSET_ARGS + 8 * word(index)));
                program.push(step(JUMP_IF_EQUAL, 0, rest, word(*arg)));
            }
            program.push(step(RETURN, 0, 0, libc::SECCOMP_RET_ERRNO | word(*errno)));
        }
        program.push(step(RETURN, 0, 0, libc::SECCOMP_RET_ALLOW));
        program
    }

    /// Runs `call` on a new thread on which the calls of `rules` fail. Where
    /// the kernel refuses the filter this panics, so the test fails: it does
    /// not skip.
    fn with_failing_calls<T: Send + 'static>(
        rules: Vec<Fail>,
        call: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        thread::spawn(move || {
            let mut filter = program(&rules);
            let prog = libc::sock_fprog {
                len: u16::try_from(filter.len()).unwrap(),
                filter: filter.as_mut_ptr(),
            };
            // SAFETY: this prctl operation takes integers only and sets one
            // flag of the calling thread. An unprivileged thread needs the
            // flag before it may install a filter.
            let flag = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, YES, NO, NO, NO) };
            assert_eq!(flag, 0, "{}", io::Error::last_os_error());
            let mode = libc::c_ulong::from(libc::SECCOMP_MODE_FILTER);
            // SAFETY: `prog` points to the `len` instructions of `filter`,
            // which lives to the end of this closure. The kernel copies them
            // during the call and keeps no pointer.
            let installed = unsafe { libc::prctl(libc::PR_SET_SECCOMP, mode, &raw const prog) };
            assert_eq!(installed, 0, "{}", io::Error::last_os_error());
            call()
        })
        .join()
        .unwrap()
    }

    /// Promise: `clear_ambient_capabilities` returns the errno of its prctl
    /// call. The rule names the call number and the first two arguments, so
    /// another prctl call of the same thread passes; the test makes one.
    #[test]
    fn a_failed_prctl_is_returned_by_clear_ambient_capabilities() {
        let arguments: &[_] = &[libc::PR_CAP_AMBIENT, libc::PR_CAP_AMBIENT_CLEAR_ALL];
        let rules = vec![(libc::SYS_prctl, arguments, libc::EXDEV)];
        let (result, other_prctl) = with_failing_calls(rules, || {
            let result = clear_ambient_capabilities();
            // SAFETY: this prctl operation takes integers only and reads the
            // flag that the helper set on this thread.
            let other = unsafe { libc::prctl(libc::PR_GET_NO_NEW_PRIVS, NO, NO, NO, NO) };
            (result, other)
        });
        assert_eq!(errno(result), Some(libc::EXDEV));
        assert_eq!(other_prctl, 1);
    }

    /// Promise: when capget fails, the drop returns the errno of that step.
    /// The filter answers capset, the later call, with another errno: a drop
    /// that went on and returned the result of the later call fails this
    /// test. The test does not show that the later call was not made by a
    /// drop that still returns the first errno.
    #[test]
    fn a_failed_capget_is_returned_by_the_drop() {
        let rules = vec![
            (libc::SYS_capget, &[][..], libc::ENOTTY),
            (libc::SYS_capset, &[][..], libc::ESPIPE),
        ];
        let result = with_failing_calls(rules, || {
            drop_effective_capability_for_current_thread(CAP_SYS_ADMIN)
        });
        assert_eq!(errno(result), Some(libc::ENOTTY));
    }

    /// Promise: when capget passes and capset fails, the drop returns the
    /// errno of capset.
    #[test]
    fn a_failed_capset_is_returned_by_the_drop() {
        let rules = vec![(libc::SYS_capset, &[][..], libc::ESPIPE)];
        let result = with_failing_calls(rules, || {
            drop_effective_capability_for_current_thread(CAP_SYS_ADMIN)
        });
        assert_eq!(errno(result), Some(libc::ESPIPE));
    }

    // The three tests below make, in turn, each of the three steps of
    // `configure_current_process_capabilities` fail: the clearing of the
    // ambient set, the capset call, and the raising of an ambient capability.
    // The function must return the errno of the step that failed. The process
    // of the test execs nothing, and the filter and every change stay on the
    // thread that the helper made.

    /// Promise: when the ambient set cannot be cleared, the function returns
    /// the errno of that step. The filter answers capset, the later call,
    /// with another errno: a function that went on and returned the result of
    /// the later call fails this test. The test does not show that the later
    /// call was not made by a function that still returns the first errno.
    #[test]
    fn configure_returns_the_errno_of_a_failed_ambient_clear() {
        let rules = vec![
            (libc::SYS_prctl, AMBIENT_CLEAR, libc::EXDEV),
            (libc::SYS_capset, &[][..], libc::ESPIPE),
        ];
        let result = with_failing_calls(rules, || {
            configure_current_process_capabilities(&[CAP_SYS_ADMIN])
        });
        assert_eq!(errno(result), Some(libc::EXDEV));
    }

    /// Promise: when capset fails, the function returns the errno of that
    /// step. The filter answers the raising of an ambient capability, the
    /// later call, with another errno: a function that went on and returned
    /// the result of the later call fails this test. The test does not show
    /// that the later call was not made by a function that still returns the
    /// first errno.
    #[test]
    fn configure_returns_the_errno_of_a_failed_capset() {
        let rules = vec![
            (libc::SYS_capset, &[][..], libc::ESPIPE),
            (libc::SYS_prctl, AMBIENT_RAISE, libc::EXDEV),
        ];
        let result = with_failing_calls(rules, || {
            configure_current_process_capabilities(&[CAP_SYS_ADMIN])
        });
        assert_eq!(errno(result), Some(libc::ESPIPE));
    }

    /// Promise: when an ambient capability cannot be raised, the function
    /// returns the errno of that step. The thread of the test may hold no
    /// capability, and capset then refuses the request before the raise is
    /// reached. So the filter answers capset with 0 and the kernel does not
    /// run it: the function goes on to the raise, which the filter makes
    /// fail. The test asks for one capability, so no call comes after that
    /// raise: a function that dropped its result returns `Ok` and fails this
    /// test.
    #[test]
    fn configure_returns_the_errno_of_a_failed_ambient_raise() {
        let rules = vec![
            (libc::SYS_capset, &[][..], NOT_RUN_AND_ANSWERED_0),
            (libc::SYS_prctl, AMBIENT_RAISE, libc::EXDEV),
        ];
        let result = with_failing_calls(rules, || {
            configure_current_process_capabilities(&[CAP_SYS_ADMIN])
        });
        assert_eq!(errno(result), Some(libc::EXDEV));
    }
}
