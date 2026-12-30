//! Whether a process of this machine has ended, read in `/proc`.

use std::ffi::OsString;
use std::fs;
use std::io;

use nix::errno::Errno;
use nix::sys::signal::kill;
use nix::unistd::Pid;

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

/// Whether the process that started at `recorded` is gone as a whole. A dead
/// first thread is not enough: another one can still be in the kernel.
fn gone_by(state: &str, started: u64, only_leader: bool, recorded: u64) -> bool {
    started != recorded || (state == "Z" && only_leader)
}

/// Whether the threads listed for a process are its first one and no other.
/// One that does not read makes the whole list not known.
fn only_leader(threads: impl Iterator<Item = io::Result<OsString>>, pid: i32) -> io::Result<bool> {
    let threads = threads.collect::<io::Result<Vec<_>>>()?;
    Ok(threads == [OsString::from(pid.to_string())])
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

/// When the process started, in the kernel's ticks since the boot, or `None`
/// when the kernel has no such process. One that `/proc` only does not show is
/// an error.
pub fn process_started(pid: i32) -> io::Result<Option<u64>> {
    match read_stat(pid) {
        Ok(stat) => Ok(Some(state_and_start(&stat)?.1)),
        Err(error) if no_such(&error) && unknown_to_kernel(pid) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether the process that started at `recorded` is gone as a whole.
/// Every error but "there is no such process" says not known.
pub fn process_ended(pid: i32, recorded: u64) -> io::Result<bool> {
    let stat = match read_stat(pid) {
        Ok(stat) => stat,
        Err(error) if no_such(&error) => return Ok(unknown_to_kernel(pid)),
        Err(error) => return Err(error),
    };
    let (state, started) = state_and_start(&stat)?;
    let threads = match fs::read_dir(format!("/proc/{pid}/task")) {
        Ok(threads) => threads,
        Err(error) if no_such(&error) => return Ok(unknown_to_kernel(pid)),
        Err(error) => return Err(error),
    };
    let threads = threads.map(|thread| thread.map(|thread| thread.file_name()));
    Ok(gone_by(
        state,
        started,
        only_leader(threads, pid)?,
        recorded,
    ))
}

#[cfg(test)]
mod tests;
