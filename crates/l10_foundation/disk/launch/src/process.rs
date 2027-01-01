//! Whether a process of this machine has ended, read in `/proc`.

use std::fs;
use std::io;

use nix::errno::Errno;
use nix::sys::signal::kill;
use nix::unistd::Pid;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{PidfdFlags, pidfd_open};

/// The state and the start time in the text of `/proc/<pid>/stat`.
pub fn state_and_start(stat: &str) -> io::Result<(&str, u64)> {
    // The name before them may hold spaces and brackets.
    let mut fields = stat
        .rsplit_once(')')
        .map_or("", |(_, rest)| rest)
        .split_whitespace();
    let state = fields.next();
    // The start time is the 22nd field, and the state the 3rd.
    let started = fields.nth(18).and_then(|field| field.parse().ok());
    state
        .zip(started)
        .ok_or_else(|| io::Error::other("a process status does not parse"))
}

/// The text of `/proc/<pid>/stat`. The name in it can be cut in the middle of
/// a character, and the fields that are read are all ASCII.
fn read_stat(pid: i32) -> io::Result<String> {
    let stat = fs::read(format!("/proc/{pid}/stat"))?;
    Ok(String::from_utf8_lossy(&stat).into_owned())
}

/// Whether a read in `/proc/<pid>` failed for want of the process. One that is
/// reaped while its file is open reads as `ESRCH`.
fn no_such(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ESRCH)
}

/// Whether the kernel has no process of this number. A `/proc` can also hide
/// one.
fn unknown_to_kernel(pid: i32) -> bool {
    kill(Pid::from_raw(pid), None) == Err(Errno::ESRCH)
}

/// What a failed read of a process says: `None` when there is none.
fn absent<T>(read: io::Result<T>, pid: i32) -> io::Result<Option<T>> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(error) if no_such(&error) && unknown_to_kernel(pid) => Ok(None),
        Err(error) => Err(error),
    }
}

/// When the process started, in the kernel's ticks since the boot, or `None`
/// when the kernel has no such process. One that `/proc` only does not show is
/// an error.
pub fn process_started(pid: i32) -> io::Result<Option<u64>> {
    absent(read_stat(pid), pid)?
        .map(|stat| Ok(state_and_start(&stat)?.1))
        .transpose()
}

/// Whether the process that started at `recorded` is gone as a whole: every
/// thread of it has exited. Every error says not known.
pub fn process_ended(pid: i32, recorded: u64) -> io::Result<bool> {
    let number = Some(pid)
        .filter(|pid| *pid > 0)
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    // Opened before the start time is read: if the number goes to another
    // process in between, it is that one's start time that is read.
    let process = match pidfd_open(number, PidfdFlags::empty()) {
        Ok(process) => Some(process),
        Err(rustix::io::Errno::SRCH) => return Ok(true),
        // The number of a thread that is not the first of its process.
        Err(rustix::io::Errno::INVAL | rustix::io::Errno::NOENT) => None,
        Err(error) => return Err(error.into()),
    };
    let stat = match read_stat(pid) {
        Ok(stat) => stat,
        Err(error) if no_such(&error) => return Ok(unknown_to_kernel(pid)),
        Err(error) => return Err(error),
    };
    if state_and_start(&stat)?.1 != recorded {
        return Ok(true);
    }
    let process = process.ok_or_else(|| io::Error::other("the number is a thread's"))?;
    // Readable once the whole thread group has exited. A dead first thread is
    // not enough, and the kernel answers for all of them at once.
    let mut polled = [PollFd::new(&process, PollFlags::IN)];
    Ok(poll(&mut polled, Some(&Timespec::default()))? > 0)
}

#[cfg(test)]
mod tests;
