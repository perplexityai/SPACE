//! Builds a [`Command`] that runs a program as root: the program itself when
//! [`effective_uid`] reads 0, otherwise `sudo <program>`. The command has no
//! deadline, output limit or child signal policy; for a bounded command use
//! `pplx-space-host-command`.

use std::fs;
use std::process::Command;

/// The process's effective uid, the second value of the `Uid:` line in
/// `/proc/self/status`. `None` when that file cannot be read or the line
/// cannot be parsed, as on a platform without procfs.
pub fn effective_uid() -> Option<u32> {
    fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|line| line.starts_with("Uid:"))
        .and_then(|line| line.split_whitespace().nth(2))
        .and_then(|value| value.parse::<u32>().ok())
}

/// A command that runs `program` as root: `program` itself when
/// [`effective_uid`] is `Some(0)`, otherwise `sudo` with `program` as its
/// first argument, including when the uid cannot be read. Arguments the
/// caller adds follow `program`.
pub fn command_as_root(program: &str) -> Command {
    if effective_uid() == Some(0) {
        Command::new(program)
    } else {
        let mut cmd = Command::new("sudo");
        cmd.arg(program);
        cmd
    }
}
