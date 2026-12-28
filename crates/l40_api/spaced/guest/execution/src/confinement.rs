//! Compile grants once in the trusted launcher, never in a forked child.
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pplx_space_guest_process::GuestUserName;
use pplx_space_policy_decision::{Action, Decision, PathPolicy, Target, valid_path};
use rustix::fs::{CWD, Mode, OFlags, ResolveFlags, openat2};
use tokio::process::Command;
use tonic::Status;

/// How a trusted launcher handles a guest without Landlock ABI 3.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LandlockPolicy {
    #[default]
    Required,
    /// Keep RPC checks, but allow unmediated access by launched programs.
    BestEffort,
}

/// Protection actually selected for a configured service.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfinementLevel {
    Landlock,
    RpcOnly,
}

/// Additive grants against a trusted guest filesystem at startup.
/// Read/write does not imply execute. Executables must be individual files.
#[derive(Clone, Debug, Default)]
pub struct Confinement {
    pub landlock: LandlockPolicy,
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
    pub(crate) enforcement: Enforcement,
    user: GuestUserName,
    policy: PathPolicy,
}

pub(crate) enum Enforcement {
    Landlock(Arc<OwnedFd>),
    RpcOnly,
}

impl Confinement {
    pub(crate) fn compile(self, user: GuestUserName) -> io::Result<Arc<Ruleset>> {
        let enforcement = match probe() {
            Ok(()) => Enforcement::Landlock(Arc::new(create_ruleset()?)),
            Err(error)
                if self.landlock == LandlockPolicy::BestEffort
                    && error.kind() == io::ErrorKind::Unsupported =>
            {
                tracing::warn!(%error, "RPC-only confinement: guest processes can access files and launch descendants outside the profile");
                Enforcement::RpcOnly
            }
            Err(error) => return Err(error),
        };
        let mut policy = PathPolicy::default();
        for (paths, rights) in [
            (&self.read_only, READ),
            (&self.read_write, READ | WRITE),
            (&self.execute, EXECUTE),
        ] {
            for path in paths {
                add_rule(&enforcement, &mut policy, path, rights)?;
            }
        }
        Ok(Arc::new(Ruleset {
            enforcement,
            user,
            policy,
        }))
    }
}

fn probe() -> io::Result<()> {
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
        let error = io::Error::last_os_error();
        if !matches!(error.raw_os_error(), Some(libc::ENOSYS | libc::EOPNOTSUPP)) {
            return Err(error);
        }
        return Err(io::Error::new(io::ErrorKind::Unsupported, error));
    }
    if abi < 3 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Landlock ABI 3 required",
        ));
    }
    Ok(())
}

fn create_ruleset() -> io::Result<OwnedFd> {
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
    Ok(unsafe { OwnedFd::from_raw_fd(raw as RawFd) })
}

fn add_rule(
    enforcement: &Enforcement,
    policy: &mut PathPolicy,
    path: &Path,
    mut rights: u64,
) -> io::Result<()> {
    if !valid_path(path) {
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
    let target = if metadata.is_dir() {
        Target::Tree
    } else {
        Target::Exact
    };
    for (mask, action) in [
        (READ_FILE, Action::Read),
        (WRITE_FILE, Action::Write),
        (EXECUTE, Action::Execute),
    ] {
        if rights & mask != 0 {
            policy
                .add(action, target, path, Decision::Allow)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        }
    }
    let Enforcement::Landlock(fd) = enforcement else {
        return Ok(());
    };
    if (metadata.is_file() || metadata.is_dir())
        && rights & WRITE_FILE != 0
        && let Some(parent) = path.parent()
    {
        policy
            .add(
                Action::CheckDirectory,
                Target::Exact,
                parent,
                Decision::Allow,
            )
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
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
    pub(crate) fn level(&self) -> ConfinementLevel {
        match self.enforcement {
            Enforcement::Landlock(_) => ConfinementLevel::Landlock,
            Enforcement::RpcOnly => ConfinementLevel::RpcOnly,
        }
    }

    pub(crate) fn read(&self, path: &str) -> Result<(), Status> {
        self.require_file(Action::Read, path)
    }

    pub(crate) fn check_only_parent(&self, path: &str) -> bool {
        self.policy.evaluate(Action::CheckDirectory, path) == Decision::Allow
            && self.policy.evaluate(Action::Write, path) != Decision::Allow
    }

    pub(crate) fn write(&self, path: &str) -> Result<(), Status> {
        // Only the kernel can distinguish a permitted in-place write from
        // creating a temporary sibling and renaming it over the destination.
        if self.level() == ConfinementLevel::RpcOnly {
            self.require_writable_parent(path)?;
        }
        self.require_file(Action::Write, path)
    }

    pub(crate) fn require_writable_parent(&self, path: &str) -> Result<(), Status> {
        if Path::new(path)
            .parent()
            .is_some_and(|parent| self.policy.evaluate(Action::Write, parent) == Decision::Allow)
        {
            Ok(())
        } else {
            Err(Status::permission_denied("parent directory not writable"))
        }
    }

    fn require_file(&self, action: Action, path: &str) -> Result<(), Status> {
        if self.policy.evaluate(action, path) != Decision::Allow {
            return Err(Status::permission_denied("file access not granted"));
        }
        Ok(())
    }

    pub(crate) fn require_user(&self, user: &GuestUserName) -> Result<(), Status> {
        if user != &self.user {
            return Err(Status::permission_denied("account not granted"));
        }
        Ok(())
    }

    pub(crate) fn configure(&self, command: &mut Command) -> Result<(), Status> {
        // Admission never searches a workload-controlled PATH.
        let program = command.as_std().get_program();
        if self.policy.evaluate(Action::Execute, program) != Decision::Allow {
            return Err(Status::permission_denied("executable not granted"));
        }
        let Enforcement::Landlock(fd) = &self.enforcement else {
            return Ok(());
        };
        let fd = Arc::clone(fd);
        // SAFETY: credentials already installed no_new_privs. Only the
        // restriction syscall and errno access run between fork and exec.
        unsafe { command.pre_exec(move || restrict(fd.as_raw_fd())) };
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
