//! How the server of a sandbox gives up root, and how it, and the node
//! manager after it, read that it did. The unit starts it as root with the
//! three capabilities that this needs and no more.

use std::io;

use nix::unistd::{Gid, Uid, setgroups, setresgid, setresuid};

/// In front of the verb of a server that starts as root: `--run-as UID:GID`.
pub const RUN_AS: &str = "--run-as";

/// Why a process is not the plain user it has to be.
#[derive(Debug, thiserror::Error)]
pub enum DropError {
    #[error("user 0 and group 0 are root")]
    Root,
    #[error("{step} failed")]
    Step {
        step: &'static str,
        #[source]
        source: io::Error,
    },
    #[error("failed to read the status of the process")]
    Status(#[source] io::Error),
    #[error("{field} is \"{found}\"")]
    Kept { field: &'static str, found: String },
    #[error("{0} is not there")]
    NotThere(&'static str),
    #[error("the process can become root again")]
    Back,
}

/// Gives up root for `uid` and `gid`, for good, and checks it. Only the
/// calling thread is changed, so it is called while there is no other one.
///
/// The groups and the bounding set go first: both need a capability that the
/// change of user takes away. An error leaves a process that must end.
pub fn drop_to(uid: u32, gid: u32) -> Result<(), DropError> {
    if uid == 0 || gid == 0 {
        return Err(DropError::Root);
    }
    let (uid, gid) = (Uid::from_raw(uid), Gid::from_raw(gid));
    setgroups(&[]).map_err(|errno| step("setgroups", errno.into()))?;
    drop_bounding_set().map_err(|error| step("dropping the bounding set", error))?;
    setresgid(gid, gid, gid).map_err(|errno| step("setresgid", errno.into()))?;
    setresuid(uid, uid, uid).map_err(|errno| step("setresuid", errno.into()))?;
    // Leaving user 0 cleared the permitted, effective and ambient sets; this
    // also empties the inheritable one.
    empty_sets().map_err(|error| step("capset", error))?;
    no_new_privileges().map_err(|error| step("no new privileges", error))?;

    let status = std::fs::read_to_string("/proc/thread-self/status").map_err(DropError::Status)?;
    dropped(&status, uid.as_raw(), gid.as_raw())?;
    let threads = field(&status, "Threads")?;
    if threads != ["1"] {
        return Err(kept("Threads", &threads));
    }
    let root = Uid::from_raw(0);
    match setresuid(root, root, root) {
        Err(nix::errno::Errno::EPERM) => Ok(()),
        _ => Err(DropError::Back),
    }
}

/// Passes if `status`, the `status` file of a process or thread in `/proc`,
/// is that of `uid` and `gid` with no other group and no capability at all.
pub fn dropped(status: &str, uid: u32, gid: u32) -> Result<(), DropError> {
    let (uid, gid) = (uid.to_string(), gid.to_string());
    if uid == "0" || gid == "0" {
        return Err(DropError::Root);
    }
    for (name, wanted) in [("Uid", &uid), ("Gid", &gid)] {
        let found = field(status, name)?;
        if found.len() != 4 || found.iter().any(|id| id != wanted) {
            return Err(kept(name, &found));
        }
    }
    // A unit with a group of its own may list it here.
    let groups = field(status, "Groups")?;
    if groups.iter().any(|group| *group != gid) {
        return Err(kept("Groups", &groups));
    }
    for name in ["CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"] {
        let found = field(status, name)?;
        if !matches!(found.as_slice(), [set] if u64::from_str_radix(set, 16) == Ok(0)) {
            return Err(kept(name, &found));
        }
    }
    let found = field(status, "NoNewPrivs")?;
    if found != ["1"] {
        return Err(kept("NoNewPrivs", &found));
    }
    Ok(())
}

/// The words of the line `name:`. A missing line proves nothing.
fn field<'a>(status: &'a str, name: &'static str) -> Result<Vec<&'a str>, DropError> {
    status
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        .map(|words| words.split_whitespace().collect())
        .ok_or(DropError::NotThere(name))
}

fn kept(field: &'static str, found: &[&str]) -> DropError {
    DropError::Kept {
        field,
        found: found.join(" "),
    }
}

fn step(step: &'static str, source: io::Error) -> DropError {
    DropError::Step { step, source }
}

fn drop_bounding_set() -> io::Result<()> {
    for capability in 0..u64::from(u64::BITS) {
        // SAFETY: this `prctl` takes numbers only.
        if unsafe { libc::prctl(libc::PR_CAPBSET_DROP, capability, 0, 0, 0) } != 0 {
            let error = io::Error::last_os_error();
            // The first number past the last capability of this kernel.
            return match error.raw_os_error() {
                Some(libc::EINVAL) if capability > 0 => Ok(()),
                _ => Err(error),
            };
        }
    }
    Ok(())
}

fn empty_sets() -> io::Result<()> {
    #[repr(C)]
    struct Header {
        version: u32,
        pid: i32,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Set {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }
    // `_LINUX_CAPABILITY_VERSION_3`, which takes two sets of 32 bits.
    let header = Header {
        version: 0x2008_0522,
        pid: 0,
    };
    let none = [Set {
        effective: 0,
        permitted: 0,
        inheritable: 0,
    }; 2];
    // SAFETY: both point to what the version says, for the length of the call.
    match unsafe { libc::syscall(libc::SYS_capset, &raw const header, none.as_ptr()) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn no_new_privileges() -> io::Result<()> {
    // SAFETY: this `prctl` takes numbers only.
    match unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(test)]
#[path = "drop_user/tests.rs"]
mod tests;
