use super::{
    ProcessHandle, process_state_from_status, validate_process_pid, validate_raw_process_pid,
};
use std::os::unix::process::ExitStatusExt;

#[test]
fn reject_process_group_pids() {
    validate_process_pid(0).unwrap_err();
    validate_raw_process_pid(0).unwrap_err();
    validate_raw_process_pid(-1).unwrap_err();
}

#[test]
fn reject_own_process_pids() {
    let pid = std::process::id();
    validate_process_pid(pid).unwrap_err();
    validate_raw_process_pid(pid as i32).unwrap_err();
}

#[test]
fn accept_positive_process_pids() {
    let pid = if std::process::id() == 1 { 2 } else { 1 };
    assert_eq!(validate_process_pid(pid).unwrap(), pid as libc::pid_t);
    assert_eq!(
        validate_raw_process_pid(pid as i32).unwrap(),
        pid as libc::pid_t
    );
}

#[test]
fn process_handle_rejects_process_group_pid() {
    ProcessHandle::open(0).unwrap_err();
}

#[test]
fn process_handle_signals_opened_process() {
    // Include the upper real-time signal, 64: named-only signal enums
    // would reject it even though the kernel accepts it.
    for signal in [libc::SIGTERM, 64] {
        let mut child = std::process::Command::new("sleep")
            .arg("10")
            .spawn()
            .unwrap();
        let handle = ProcessHandle::open(child.id()).unwrap();

        assert!(handle.signal(signal).unwrap());
        let status = child.wait().unwrap();
        assert_eq!(status.signal(), Some(signal));
        assert!(
            !handle.signal(signal).unwrap(),
            "a reaped process is never signaled again"
        );
    }
}

struct KillAndReapChild(std::process::Child);

impl Drop for KillAndReapChild {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|status| status.is_some()) {
            return;
        }
        if let Err(error) = self.0.kill() {
            tracing::warn!(%error, "failed to kill test child during cleanup");
        }
        if let Err(error) = self.0.wait() {
            tracing::warn!(%error, "failed to reap test child during cleanup");
        }
    }
}

#[test]
fn process_exit_check_survives_signal_interruption() {
    use nix::sys::signal::{SaFlags, SigAction, SigHandler, SigSet, Signal, sigaction};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    // A SIGCHLD handler runs whenever a child exits, and poll(2)
    // is never restarted after a handler, whatever SA_RESTART says.
    static HANDLED: AtomicUsize = AtomicUsize::new(0);
    extern "C" fn count_signal(_: libc::c_int) {
        HANDLED.fetch_add(1, Ordering::Relaxed);
    }
    const SIGNALS: usize = 2_000;

    let child = KillAndReapChild(
        std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap(),
    );
    let handle = ProcessHandle::open(child.0.id()).unwrap();
    let action = SigAction::new(
        SigHandler::Handler(count_signal),
        SaFlags::empty(),
        SigSet::empty(),
    );
    // SAFETY: the handler only touches an atomic, and the previous action is
    // restored before the test returns.
    let previous = unsafe { sigaction(Signal::SIGCHLD, &action) }.unwrap();
    let process = rustix::process::getpid();
    let thread = rustix::thread::gettid();
    let done = AtomicBool::new(false);
    let deadline = Instant::now() + Duration::from_secs(20);
    let result = std::thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                // SAFETY: tgkill signals only this test's own polling thread.
                unsafe {
                    libc::syscall(
                        libc::SYS_tgkill,
                        process.as_raw_nonzero().get(),
                        thread.as_raw_nonzero().get(),
                        libc::SIGCHLD,
                    );
                }
                std::thread::yield_now();
            }
        });
        let result = (|| {
            while HANDLED.load(Ordering::Relaxed) < SIGNALS {
                if Instant::now() >= deadline {
                    return Err(format!(
                        "only {} signals arrived",
                        HANDLED.load(Ordering::Relaxed)
                    ));
                }
                match handle.has_exited() {
                    Ok(false) => {}
                    other => return Err(format!("live child observed as {other:?}")),
                }
            }
            Ok(())
        })();
        done.store(true, Ordering::Relaxed);
        result
    });
    // SAFETY: restores the action this test replaced.
    unsafe { sigaction(Signal::SIGCHLD, &previous) }.unwrap();
    result.unwrap();
}

#[test]
fn parses_proc_status_state() {
    let status = "Name:\tfirecracker\nState:\tZ (zombie)\nPid:\t123\n";
    assert_eq!(process_state_from_status(status), Some('Z'));

    let status = "Name:\tfirecracker\nState:\tS (sleeping)\nPid:\t123\n";
    assert_eq!(process_state_from_status(status), Some('S'));

    assert_eq!(process_state_from_status("Name:\tfirecracker\n"), None);
}
