//! Finds extras through the processes in SPACE's cgroup tree, for a host whose
//! namespace directory also holds namespaces SPACE doesn't own. A namespace
//! carries guest traffic only while some process holds a descriptor attached
//! to its tap, since a tap with none has no carrier, and every VMM attaches
//! its tap only after joining the tree. So the census requires each member's
//! tasks to run, and each tap it holds to sit, in the namespace of a standing
//! slot its own sandbox holds, with one tap holder per namespace. A namespace
//! no member reaches is ignored. A VMM outside the tree is not seen at all.
//!
//! Membership is the kernel's: a member is a process listed in a cgroup's
//! `cgroup.procs` after a pidfd pinned it, read through `/proc` and kept only
//! if it is still running afterwards, so an exited or reused PID is never
//! judged on another process's evidence. The tree's directory name attributes
//! a member to a sandbox; a wrong name can only produce a gap. Anything that
//! can't be read about a live member makes the census incomplete.
//!
//! Not covered: a VMM outside the tree; a process that moves between tree
//! cgroups mid-scan, which SPACE never does, and may then be read in neither;
//! and a tap kept attached by no descriptor table, such as one registered
//! with io_uring or in flight over a socket.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::path::{Path, PathBuf};
use std::time::Instant;

use super::super::{NamespaceIdentity, SlotHost, identity};
use super::CensusGap;
use crate::launch::ProcessHandle;

#[cfg(test)]
mod tests;

/// A kernel thread. Only the kernel sets it, and such a thread holds no tap.
const PF_KTHREAD: u64 = 0x0020_0000;
/// `linux/kcmp.h`: whether two tasks share one descriptor table.
const KCMP_FILES: libc::c_int = 2;
/// The tun and tap character device, `/dev/net/tun`.
const TUN_DEVICE: (u32, u32) = (10, 200);
/// `/dev/vhost-net`, which can carry a tap's frames after its descriptor is
/// closed.
const VHOST_NET_DEVICE: (u32, u32) = (10, 238);
/// Drivers whose character devices are taps of their own; their majors are
/// assigned at load.
const TAP_DRIVERS: [&str; 2] = ["macvtap", "ipvtap"];

/// What a scan of the tree found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Scanned {
    /// Each member no standing slot accounts for, as `/proc/<pid>`, by PID.
    pub(super) extras: Vec<PathBuf>,
    /// The tree, or something about a live member, couldn't be read.
    pub(super) unreadable: bool,
    /// Listed processes left unexamined at the deadline.
    pub(super) omitted: u64,
}

/// One cgroup of the tree as first listed.
struct Cgroup {
    path: PathBuf,
    /// The sandbox its top-level directory names, `<id>` or `sbx-<id>`.
    sandbox: Option<String>,
    listed: Vec<u32>,
}

enum Member {
    Kernel,
    Process {
        namespaces: HashSet<NamespaceIdentity>,
        taps: HashSet<NamespaceIdentity>,
    },
}

/// Judges every member of `tree` against `accepted`, each standing slot's
/// pinned namespace with the sandbox its record holds. `Unowned` when `tree`
/// is not a cgroup v2 hierarchy, as on a v1 host, so there is no boundary.
pub(super) fn scan(
    tree: &Path,
    accepted: &HashMap<NamespaceIdentity, &str>,
    host: &dyn SlotHost,
    deadline: Instant,
) -> Result<Scanned, CensusGap> {
    match nix::sys::statfs::statfs(tree) {
        Ok(fs) if fs.filesystem_type() == nix::sys::statfs::CGROUP2_SUPER_MAGIC => {}
        Ok(_) | Err(nix::errno::Errno::ENOENT) => return Err(CensusGap::Unowned),
        Err(error) => {
            tracing::debug!(tree = %tree.display(), %error, "cannot inspect the process tree");
            return Ok(Scanned {
                unreadable: true,
                ..Scanned::default()
            });
        }
    }
    let mut scanned = Scanned::default();
    let devices = std::fs::read_to_string("/proc/devices");
    let majors = match devices.and_then(|devices| tap_majors(&devices)) {
        Ok(majors) => majors,
        Err(error) => {
            tracing::debug!(%error, "cannot read the character device majors");
            scanned.unreadable = true;
            return Ok(scanned);
        }
    };
    let cgroups = cgroups(tree, &mut scanned.unreadable);
    let (mut extras, mut holders) = (BTreeSet::new(), HashMap::<_, BTreeSet<u32>>::new());
    for (index, cgroup) in cgroups.iter().enumerate() {
        if Instant::now() >= deadline {
            let left = cgroups.iter().skip(index).map(|cgroup| cgroup.listed.len());
            scanned.omitted = left.sum::<usize>() as u64;
            break;
        }
        host.tree_listed(&cgroup.path);
        let mut pinned = Vec::with_capacity(cgroup.listed.len());
        for &pid in &cgroup.listed {
            match ProcessHandle::open(pid) {
                Ok(handle) => pinned.push(handle),
                Err(error) if error.is_not_found() => {}
                Err(error) => {
                    tracing::debug!(pid, %error, "cannot pin a process in the tree");
                    scanned.unreadable = true;
                }
            }
        }
        // Listed again once pinned, so each pin is the listed process and not
        // one that reused its PID after the first listing.
        let Some(members) = procs(&cgroup.path, &mut scanned.unreadable) else {
            continue;
        };
        host.tree_pinned(&cgroup.path);
        let members: HashSet<_> = members.into_iter().collect();
        for handle in pinned
            .iter()
            .filter(|handle| members.contains(&handle.pid()))
        {
            let pid = handle.pid();
            let (namespaces, taps) = match examine(handle, &majors) {
                Ok(Some(Member::Process { namespaces, taps })) => (namespaces, taps),
                Ok(Some(Member::Kernel) | None) => continue,
                Err(error) => {
                    tracing::debug!(pid, %error, "cannot read a process in the tree");
                    scanned.unreadable = true;
                    continue;
                }
            };
            let sandbox = cgroup.sandbox.as_deref();
            let held = |namespace| sandbox.is_some() && accepted.get(namespace).copied() == sandbox;
            if !namespaces.iter().chain(&taps).all(held) {
                extras.insert(pid);
            }
            for tap in taps {
                holders.entry(tap).or_default().insert(pid);
            }
        }
    }
    // Two guests in one namespace: neither can be told apart as the slot's.
    for holders in holders.into_values().filter(|holders| holders.len() > 1) {
        extras.extend(holders);
    }
    scanned.extras = extras
        .into_iter()
        .map(|pid| PathBuf::from(format!("/proc/{pid}")))
        .collect();
    Ok(scanned)
}

/// Every cgroup under `tree`, `tree` included, with what it listed. A cgroup
/// removed meanwhile held no process when it went.
fn cgroups(tree: &Path, unreadable: &mut bool) -> Vec<Cgroup> {
    let (mut found, mut pending) = (Vec::new(), vec![(tree.to_path_buf(), None)]);
    while let Some((path, sandbox)) = pending.pop() {
        let entries = match std::fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(error) if gone(&error) => continue,
            Err(error) => {
                tracing::debug!(cgroup = %path.display(), %error, "cannot list a cgroup");
                *unreadable = true;
                continue;
            }
        };
        for entry in entries {
            let entry = match entry.and_then(|entry| Ok((entry.file_type()?, entry))) {
                Ok((kind, entry)) if kind.is_dir() => entry,
                Ok(_) => continue,
                Err(error) => {
                    tracing::debug!(cgroup = %path.display(), %error, "cannot list a cgroup");
                    *unreadable = true;
                    continue;
                }
            };
            let sandbox = sandbox.clone().or_else(|| {
                let name = entry.file_name().to_string_lossy().into_owned();
                Some(
                    name.strip_prefix("sbx-")
                        .map_or(name.clone(), str::to_owned),
                )
            });
            pending.push((entry.path(), sandbox));
        }
        if let Some(listed) = procs(&path, unreadable) {
            found.push(Cgroup {
                path,
                sandbox,
                listed,
            });
        }
    }
    found
}

/// The PIDs `cgroup` lists now, or None if it is gone or unreadable.
fn procs(cgroup: &Path, unreadable: &mut bool) -> Option<Vec<u32>> {
    let listed = match std::fs::read_to_string(cgroup.join("cgroup.procs")) {
        Ok(listed) => listed,
        Err(error) if gone(&error) => return None,
        Err(error) => {
            tracing::debug!(cgroup = %cgroup.display(), %error, "cannot list a cgroup's processes");
            *unreadable = true;
            return None;
        }
    };
    // A process outside this reader's PID namespace is listed as 0.
    let pids: Option<Vec<u32>> = listed
        .lines()
        .map(|line| line.trim().parse().ok().filter(|&pid| pid != 0))
        .collect();
    if pids.is_none() {
        tracing::debug!(cgroup = %cgroup.display(), "a cgroup lists a process this reader can't name");
        *unreadable = true;
    }
    pids
}

/// A removed cgroup's entries vanish, or read as no device.
fn gone(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ENODEV)
}

/// What the pinned process is, or None once it has exited.
fn examine(handle: &ProcessHandle, tap_majors: &[u32]) -> io::Result<Option<Member>> {
    let read = read_member(handle, tap_majors);
    // Read by PID, so it describes the pinned process only if that process
    // still runs now, which keeps its PID from being reused.
    if handle.has_exited()? {
        return Ok(None);
    }
    read.map(Some)
}

fn read_member(handle: &ProcessHandle, tap_majors: &[u32]) -> io::Result<Member> {
    let pid = handle.pid();
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    if kernel_thread(&stat)? {
        return Ok(Member::Kernel);
    }
    // A thread can enter its own namespace, so each one is read.
    let mut namespaces = HashSet::new();
    for task in std::fs::read_dir(format!("/proc/{pid}/task"))? {
        let task = task?;
        let tid: u32 = number(&task)?;
        match identity(std::fs::metadata(task.path().join("ns/net"))) {
            Ok(namespace) => namespaces.insert(namespace),
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        // Only the leader's table can be duplicated from, so a thread with its
        // own may hold nothing that reaches a guest network. KVM's workers,
        // such as its huge-page recovery thread, have no table at all.
        if tid != pid && !shares_descriptors(pid, tid)? {
            let fds = task.path().join("fd");
            if descriptors(&fds, tap_majors)?.next().is_some() {
                return Err(io::Error::other(
                    "a thread's own descriptor table holds a tap",
                ));
            }
        }
    }
    if namespaces.is_empty() {
        return Err(io::Error::other("no thread's namespace could be read"));
    }
    let mut taps = HashSet::new();
    let fds = PathBuf::from(format!("/proc/{pid}/fd"));
    for (fd, device) in descriptors(&fds, tap_majors)?.collect::<io::Result<Vec<_>>>()? {
        if device != Device::Tun {
            return Err(io::Error::other(
                "a process holds a tap only its driver can name",
            ));
        }
        let Some(descriptor) = handle.duplicate_descriptor(fd)? else {
            continue;
        };
        if let Some(namespace) = tap_namespace(&descriptor)? {
            taps.insert(namespace);
        }
    }
    Ok(Member::Process { namespaces, taps })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Device {
    Tun,
    /// Carries frames to a network the census can't name from here.
    Opaque,
}

/// Each descriptor in `fds` that is a tap or may carry one's frames. An
/// empty or absent table, as a kernel worker thread's, yields none.
fn descriptors<'a>(
    fds: &Path,
    tap_majors: &'a [u32],
) -> io::Result<impl Iterator<Item = io::Result<(i32, Device)>> + 'a> {
    let entries = match std::fs::read_dir(fds) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    Ok(entries.into_iter().flatten().filter_map(move |entry| {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => return Some(Err(error)),
        };
        let fd = match number(&entry) {
            Ok(fd) => fd,
            Err(error) => return Some(Err(error)),
        };
        // By device, not path: a jailed VMM's /dev is its own. Cached
        // attributes, so a stalled FUSE or NFS file can't hold the sweep.
        let device = rustix::fs::statx(
            rustix::fs::CWD,
            entry.path(),
            rustix::fs::AtFlags::STATX_DONT_SYNC,
            rustix::fs::StatxFlags::TYPE,
        );
        match device {
            Ok(status) => device_kind(&status, tap_majors).map(|device| Ok((fd, device))),
            // Closed meanwhile.
            Err(rustix::io::Errno::NOENT) => None,
            Err(error) => Some(Err(error.into())),
        }
    }))
}

fn device_kind(status: &rustix::fs::Statx, tap_majors: &[u32]) -> Option<Device> {
    let device = (status.stx_rdev_major, status.stx_rdev_minor);
    if u32::from(status.stx_mode) & libc::S_IFMT != libc::S_IFCHR {
        None
    } else if device == TUN_DEVICE {
        Some(Device::Tun)
    } else if device == VHOST_NET_DEVICE || tap_majors.contains(&device.0) {
        Some(Device::Opaque)
    } else {
        None
    }
}

/// The majors of loaded tap drivers' character devices, from `/proc/devices`.
fn tap_majors(devices: &str) -> io::Result<Vec<u32>> {
    let character = devices
        .split("\n\n")
        .find(|section| section.starts_with("Character devices:"))
        .ok_or_else(|| io::Error::other("no character device list"))?;
    Ok(character
        .lines()
        .filter_map(|line| line.trim().split_once(' '))
        .filter(|(_, name)| TAP_DRIVERS.contains(name))
        .filter_map(|(major, _)| major.parse().ok())
        .collect())
}

fn number<T: std::str::FromStr>(entry: &std::fs::DirEntry) -> io::Result<T> {
    entry
        .file_name()
        .to_str()
        .and_then(|name| name.parse().ok())
        .ok_or_else(|| io::Error::other("a /proc entry is not a number"))
}

/// Whether `/proc/<pid>/stat` describes a kernel thread.
fn kernel_thread(stat: &str) -> io::Result<bool> {
    // The command name may hold spaces and parentheses; the fields after its
    // closing one are state, ppid, pgrp, session, tty_nr, tpgid, flags.
    let flags = stat
        .rsplit_once(')')
        .and_then(|(_, fields)| fields.split_whitespace().nth(6))
        .and_then(|flags| flags.parse::<u64>().ok())
        .ok_or_else(|| io::Error::other("unparseable process status"))?;
    Ok(flags & PF_KTHREAD != 0)
}

fn shares_descriptors(pid: u32, tid: u32) -> io::Result<bool> {
    // SAFETY: kcmp compares two tasks' descriptor tables and reads no memory
    // of this process.
    let compared = unsafe {
        libc::syscall(
            libc::SYS_kcmp,
            libc::c_long::from(pid),
            libc::c_long::from(tid),
            libc::c_long::from(KCMP_FILES),
            0 as libc::c_ulong,
            0 as libc::c_ulong,
        )
    };
    match compared {
        0 => Ok(true),
        1.. => Ok(false),
        _ => match io::Error::last_os_error() {
            // The thread exited, and its table with it.
            error if error.raw_os_error() == Some(libc::ESRCH) => Ok(true),
            error => Err(error),
        },
    }
}

/// The namespace of the tap `descriptor` is attached to, the one its guest's
/// frames enter, which the process's own namespace need not be. None while
/// it is attached to no tap, or once its number names another file.
fn tap_namespace(descriptor: &OwnedFd) -> io::Result<Option<NamespaceIdentity>> {
    let status = rustix::fs::statx(
        descriptor,
        "",
        rustix::fs::AtFlags::EMPTY_PATH | rustix::fs::AtFlags::STATX_DONT_SYNC,
        rustix::fs::StatxFlags::TYPE,
    )?;
    if device_kind(&status, &[]) != Some(Device::Tun) {
        return Ok(None);
    }
    // SAFETY: TUNGETDEVNETNS takes no argument and returns a new descriptor
    // for the tap device's current namespace, owned below.
    let namespace = unsafe { libc::ioctl(descriptor.as_raw_fd(), libc::TUNGETDEVNETNS as _) };
    if namespace < 0 {
        return match io::Error::last_os_error() {
            error if error.raw_os_error() == Some(libc::EBADFD) => Ok(None),
            error => Err(error),
        };
    }
    // SAFETY: `namespace` is a descriptor this call just received and nothing
    // else owns.
    let namespace = File::from(unsafe { OwnedFd::from_raw_fd(namespace) });
    identity(namespace.metadata()).map(Some)
}
