//! Compile grants once in the trusted launcher, never in a forked child.
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use pplx_space_guest_process::GuestUserName;
use rustix::fs::{CWD, Mode, OFlags, ResolveFlags, openat2};
use tokio::process::Command;
use tonic::Status;

/// Required, additive grants against a trusted guest filesystem at startup.
/// Read/write does not imply execute. Executables must be individual files.
#[derive(Clone, Debug, Default)]
pub struct Confinement {
    pub read_only: Vec<PathBuf>,
    pub read_write: Vec<PathBuf>,
    pub execute: Vec<PathBuf>,
}

// Linux UAPI <linux/landlock.h>. Require ABI 3: earlier versions cannot
// mediate truncate(2). Handle all 15 filesystem rights through that ABI,
// but never grant creation of devices, sockets or named pipes.
const EXECUTE: u64 = 1;
const WRITE_FILE: u64 = 1 << 1;
const READ_FILE: u64 = 1 << 2;
const READ_DIR: u64 = 1 << 3;
const REMOVE_DIR: u64 = 1 << 4;
const REMOVE_FILE: u64 = 1 << 5;
const MAKE_DIR: u64 = 1 << 7;
const MAKE_REG: u64 = 1 << 8;
const MAKE_SYM: u64 = 1 << 12;
const REFER: u64 = 1 << 13;
const TRUNCATE: u64 = 1 << 14;
const HANDLED: u64 = (TRUNCATE << 1) - 1;
const READ: u64 = READ_FILE | READ_DIR;
const WRITE: u64 =
    WRITE_FILE | TRUNCATE | REMOVE_DIR | REMOVE_FILE | MAKE_DIR | MAKE_REG | MAKE_SYM | REFER;

#[repr(C, packed)]
struct PathBeneath {
    allowed_access: u64,
    parent_fd: RawFd,
}

pub(crate) struct Ruleset {
    pub(crate) fd: OwnedFd,
    user: GuestUserName,
    programs: Vec<PathBuf>,
}

impl Confinement {
    pub(crate) fn compile(self, user: GuestUserName) -> io::Result<Arc<Ruleset>> {
        // SAFETY: the version query takes no attributes and dereferences nothing.
        let abi = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                std::ptr::null::<u64>(),
                0usize,
                1u32,
            )
        };
        if abi < 0 {
            return Err(io::Error::last_os_error());
        }
        if abi < 3 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Landlock ABI 3 required",
            ));
        }
        // SAFETY: the ABI 3 ruleset attribute is one __u64 handled_access_fs.
        let raw = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                &HANDLED,
                size_of::<u64>(),
                0u32,
            )
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: successful creation transfers a fresh CLOEXEC descriptor.
        let fd = unsafe { OwnedFd::from_raw_fd(raw as RawFd) };
        for (paths, rights) in [
            (&self.read_only, READ),
            (&self.read_write, READ | WRITE),
            (&self.execute, EXECUTE),
        ] {
            for path in paths {
                add_rule(&fd, path, rights)?;
            }
        }
        Ok(Arc::new(Ruleset {
            fd,
            user,
            programs: self.execute,
        }))
    }
}

fn add_rule(fd: &OwnedFd, path: &Path, mut rights: u64) -> io::Result<()> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected absolute grant without ..",
        ));
    }
    let file = std::fs::File::from(openat2(
        CWD,
        path,
        OFlags::PATH | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::NO_MAGICLINKS,
    )?);
    let metadata = file.metadata()?;
    if rights == EXECUTE && !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected regular executable",
        ));
    }
    if !metadata.is_dir() {
        rights &= EXECUTE | READ_FILE | WRITE_FILE | TRUNCATE;
    }
    let rule = PathBeneath {
        allowed_access: rights,
        parent_fd: file.as_raw_fd(),
    };
    // SAFETY: rule type 1 is PATH_BENEATH; both descriptors and the packed
    // attribute remain live until the kernel has copied the rule.
    if unsafe {
        libc::syscall(
            libc::SYS_landlock_add_rule,
            fd.as_raw_fd(),
            1u32,
            &rule,
            0u32,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl Ruleset {
    pub(crate) fn require_user(&self, user: &GuestUserName) -> Result<(), Status> {
        if user != &self.user {
            return Err(Status::permission_denied("account not granted"));
        }
        Ok(())
    }

    pub(crate) fn configure(self: &Arc<Self>, command: &mut Command) -> Result<(), Status> {
        // Admission never searches a workload-controlled PATH. The kernel
        // independently checks the inode at exec, including later execs.
        let program = command.as_std().get_program();
        if !self.programs.iter().any(|path| path.as_os_str() == program) {
            return Err(Status::permission_denied("executable not granted"));
        }
        let rules = Arc::clone(self);
        // SAFETY: credentials already installed no_new_privs. Only the
        // restriction syscall and errno access run between fork and exec.
        unsafe { command.pre_exec(move || restrict(rules.fd.as_raw_fd())) };
        Ok(())
    }
}

pub(crate) fn restrict(fd: RawFd) -> io::Result<()> {
    // SAFETY: the kernel validates the descriptor; there are no pointer arguments.
    if unsafe { libc::syscall(libc::SYS_landlock_restrict_self, fd, 0u32) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
