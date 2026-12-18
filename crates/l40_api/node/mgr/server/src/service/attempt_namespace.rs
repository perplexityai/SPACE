//! node-manager's private namespace for attempt disks:
//! `/space/cache/firecracker/.node-mgr-attempts/<sandbox>/<attempt disk>`.
//!
//! Sandbox-manager and template-manager run as non-root users that share the
//! cache group, so they can rename or replace entries under a sandbox's
//! group-writable cache directory. Nothing under this namespace is reachable
//! by them: both private levels are plain root-owned directories with
//! permissions `0700` (a setgid bit inherited from a node's `3775` cache
//! parents is harmless, since no group can enter them). Both ancestors,
//! `/space/cache` and `/space/cache/firecracker`, must be root-owned and
//! either not writable by group or others or sticky, so a non-root peer can't
//! rename an ancestor out from under a pinned descriptor either; `/space` and
//! `/` are trusted as part of the root filesystem. Every level is opened
//! with `O_NOFOLLOW` relative to the descriptor of the level above it, and
//! must sit on the same filesystem and mount as that level.
//!
//! Exclusion is by DAC, so it doesn't depend on a peer's version. It doesn't
//! cover build-manager, which runs as privileged root on builder nodes: it
//! never names `sandboxes/` or this namespace, so it's excluded by code audit
//! only.
//!
//! The namespace and the sandbox's cache directory must be plain directories
//! in one subvolume on one mount, so a commit's `RENAME_EXCHANGE` of the clone
//! with `instance/` stays one atomic rename. Any other topology, such as a
//! separate subvolume or a bind mount, is refused rather than worked around.
//!
//! There's no fallback to `snapshots/`: attempt disks are found only here.
//! An attempt-named entry left under `snapshots/` by an older node-manager is
//! never adopted. Settling that attempt refuses rather than reports it absent,
//! and the entry blocks new trials and ordinary preparation until it's removed.
//!
//! A namespace root on `firecracker/`'s own mount that isn't a private
//! directory owned by node-manager's user, for example one a peer made or
//! moved in before node-manager made its own, reads as never made: ordinary
//! work and read-only attempt lookups see no attempts, creating an attempt
//! disk refuses it, and it's logged. If a loose owner-owned root holds a level
//! for the sandbox at hand, that sandbox's work refuses instead, since its
//! disks aren't proven absent. Anything mounted at the root is verified, and so
//! refused, instead.
//!
//! Cleanup verifies the sandbox level and that no entry in it is a separate
//! mount before removing it. Deeper mounts can only be made by root inside a
//! directory no peer can reach, and aren't checked.
//!
//! Mixed versions and rollback: an older node-manager never looks here, so it
//! reports these disks absent, refuses to launch or commit them, answers a
//! discard with `was_present=false` while leaving them in place, and its
//! sandbox cleanup leaves `<sandbox>/` here behind. Its pending and
//! resident trial checks only see `snapshots/`, so before rolling node-manager
//! back the attempt gate must be closed and every trial here committed or
//! discarded; otherwise the old binary could capture or prepare over a live
//! trial it can't see. Cleanup that keeps the sandbox's filesystem also keeps
//! its directory here.
//!
//! Eviction: sandbox-manager can't list this namespace, so it never counts
//! these bytes toward a sandbox's eviction size. A displaced copy left by a
//! commit has no release path except node-manager's cleanup of the same
//! sandbox; routing attempt disks to production needs a release step for it.
//! Orphans are recovered only by that cleanup; there's no sweep yet.
//!
//! This doesn't serialize a commit against sandbox-manager exchanging the
//! whole sandbox cache directory during a restore, or against a peer swapping
//! two sandbox cache directories: that needs node-manager to refuse commits
//! while such a restore can run, before attempt disks are routed to
//! production.
//!
//! The node boot script's recursive `chmod` of the cache runs only right after
//! a fresh `mkfs`, before this namespace can exist; a reapplied recursive
//! `chmod` would loosen it, and each sandbox with a level there would then
//! refuse its attempt work.
use std::ffi::OsStr;
use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

use nix::sys::stat::{Mode, mkdirat};
use pplx_space_host_layout::paths::{NODE_MANAGER_ATTEMPT_DIR_NAME, SANDBOX_CACHE_DIR};
use pplx_space_sandbox_model::SandboxId;
use tonic::Status;

use super::{artifact_fs, trusted_paths};

const PRIVATE_MODE: u32 = 0o700;
const FIRECRACKER: &str = "firecracker";

fn unsupported(why: impl std::fmt::Display) -> Status {
    Status::failed_precondition(format!("attempt-disk namespace is unsupported: {why}"))
}

/// This node-manager never names an entry in a sandbox's level with a
/// leading dot; a newer one keeps its ownership records that way. Their
/// disks can't be read correctly here, so every use of the level, cleanup
/// included, refuses and keeps them.
fn refuse_newer_records(attempts: &File) -> Result<(), Status> {
    use std::os::unix::ffi::OsStrExt;
    if let Some(entry) = artifact_fs::entries(attempts)?
        .into_iter()
        .find(|name| name.as_bytes().starts_with(b"."))
    {
        return Err(Status::failed_precondition(format!(
            "attempt-disk namespace holds {} from a newer node-manager, so its disks are kept; this refusal is only a backstop, and downgrading still requires the drain and rollback-floor gate",
            entry.to_string_lossy()
        )));
    }
    Ok(())
}

/// Where the namespace lives and who must own it. Production is
/// [`AttemptRoot::node`]; tests root it in a disposable directory.
#[derive(Clone, Debug)]
pub(super) struct AttemptRoot {
    /// The trusted top, `/space/cache` on a node. `firecracker/` is below it.
    top: PathBuf,
    /// The sandbox cache directories' parent, `firecracker/sandboxes` on a node.
    sandboxes: PathBuf,
    owner: u32,
}

/// One sandbox's pinned cache directory and, when it exists, its verified
/// directory in the namespace.
#[derive(Debug)]
pub(super) struct AttemptDirs {
    pub(super) sandbox: File,
    pub(super) attempts: Option<File>,
}

#[derive(Clone, Copy)]
struct Level {
    dev: u64,
    mount: u64,
}

impl AttemptRoot {
    pub(super) fn node() -> Self {
        Self {
            top: PathBuf::from(pplx_space_host_layout::paths::SPACE_CACHE_DIR),
            sandboxes: PathBuf::from(SANDBOX_CACHE_DIR),
            owner: 0,
        }
    }

    /// A namespace under `top/firecracker`, owned by this process's user.
    #[cfg(test)]
    pub(super) fn at(top: &std::path::Path) -> Self {
        Self {
            top: top.to_path_buf(),
            sandboxes: top.join(FIRECRACKER).join("sandboxes"),
            owner: nix::unistd::geteuid().as_raw(),
        }
    }

    pub(super) fn sandbox_dir(&self, sandbox: &SandboxId) -> PathBuf {
        self.sandboxes.join(sandbox.to_string())
    }

    /// A sandbox's cache directory by its id as given, canonical or not.
    pub(super) fn sandbox_path(&self, sandbox: &str) -> PathBuf {
        self.sandboxes.join(sandbox)
    }

    /// The path of `name` in `sandbox`'s namespace directory, for consumers
    /// that take a path. Only trusted ancestors lead to it.
    pub(super) fn attempt_path(&self, sandbox: &SandboxId, name: &str) -> PathBuf {
        self.top
            .join(FIRECRACKER)
            .join(NODE_MANAGER_ATTEMPT_DIR_NAME)
            .join(sandbox.to_string())
            .join(name)
    }

    /// Open `sandbox`'s directories without creating anything. A missing
    /// namespace level reads as no attempts; a missing sandbox is `NotFound`.
    pub(super) fn open(&self, sandbox: &SandboxId) -> Result<AttemptDirs, Status> {
        self.resolve(sandbox, false)
    }

    /// Open `sandbox`'s directories, creating its private levels.
    pub(super) fn create(&self, sandbox: &SandboxId) -> Result<AttemptDirs, Status> {
        self.resolve(sandbox, true)
    }

    /// For ordinary work that only has to rule out a pending trial: `None`
    /// when the namespace root was never made, so a node that never cloned
    /// an attempt disk doesn't depend on its topology. A non-root peer can't
    /// remove the root once it exists, and anything present is verified. A
    /// root node-manager didn't make reads as never made. It doesn't need
    /// the sandbox's shared cache directory, which a peer can rename away
    /// without touching a trial here.
    pub(super) fn open_if_made(&self, sandbox: &SandboxId) -> Result<Option<File>, Status> {
        if !self.root_made(sandbox)? {
            return Ok(None);
        }
        let Some((namespace, level)) = self.open_root()? else {
            return Ok(None);
        };
        let id = sandbox.to_string();
        let attempts = self
            .private(&namespace, level, id.as_ref(), false)?
            .map(|(attempts, _)| attempts);
        if let Some(attempts) = attempts.as_ref() {
            refuse_newer_records(attempts)?;
        }
        Ok(attempts)
    }

    /// Whether the root exists as node-manager made it, for `sandbox`'s work.
    fn root_made(&self, sandbox: &SandboxId) -> Result<bool, Status> {
        let firecracker = self.top.join(FIRECRACKER);
        let root = firecracker.join(NODE_MANAGER_ATTEMPT_DIR_NAME);
        let metadata = match std::fs::symlink_metadata(&root) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(artifact_fs::error(error)),
        };
        if metadata.is_dir() && metadata.uid() == self.owner {
            if metadata.mode() & 0o777 == PRIVATE_MODE {
                return Ok(true);
            }
            // Only root can loosen a root it made, so this is far more
            // likely a directory a peer moved in. Either way, a level for
            // this sandbox in it isn't proven absent, so its work refuses.
            match std::fs::symlink_metadata(root.join(sandbox.to_string())) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(artifact_fs::error(error)),
                Ok(_) => {
                    return Err(unsupported(
                        "the attempt namespace root is loose but holds this sandbox's level",
                    ));
                }
            }
        }
        // node-manager makes the root private and nothing but root can loosen
        // it, so a loose one on firecracker/'s own mount is a directory a peer
        // moved in, such as a root-owned artifact directory, and reads as
        // never made rather than failing every sandbox's ordinary work.
        // A peer can only create an entry on firecracker/'s own mount. A
        // mount at the root is root's doing, so it's verified instead.
        // The peer can remove its entry between the lookups, which is the
        // same absence. Never made only skips a lookup: creating verifies
        // whatever is there from its own descriptor.
        let parent = trusted_paths::open_directory(&firecracker)?;
        #[cfg(test)]
        tests::between_root_lookups(&root);
        let mount = match entry_mount(&parent, NODE_MANAGER_ATTEMPT_DIR_NAME.as_ref()) {
            Ok(mount) => mount,
            Err(error) if error.code() == tonic::Code::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if mount != level_of(&parent)?.mount {
            return Ok(true);
        }
        tracing::warn!(
            path = %root.display(),
            "attempt namespace root isn't node-manager's; attempt disks are refused until it's removed"
        );
        Ok(false)
    }

    /// The verified namespace root, without any sandbox level, or `None`
    /// when it doesn't exist.
    fn open_root(&self) -> Result<Option<(File, Level)>, Status> {
        let (firecracker, level) = self.ancestors()?;
        self.private(
            &firecracker,
            level,
            NODE_MANAGER_ATTEMPT_DIR_NAME.as_ref(),
            false,
        )
    }

    fn resolve(&self, sandbox_id: &SandboxId, create: bool) -> Result<AttemptDirs, Status> {
        let sandbox = match trusted_paths::open_directory(&self.sandbox_dir(sandbox_id)) {
            Ok(sandbox) => sandbox,
            // A peer can move the shared directory away without touching the
            // namespace. Attempt disks left there aren't an absence.
            Err(error) if !create && error.code() == tonic::Code::NotFound => {
                if let Some(attempts) = self.open_if_made(sandbox_id)?
                    && !artifact_fs::entries(&attempts)?.is_empty()
                {
                    return Err(unsupported(
                        "the sandbox cache directory is missing but its attempt disks remain",
                    ));
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        if !create && !self.root_made(sandbox_id)? {
            return Ok(AttemptDirs {
                sandbox,
                attempts: None,
            });
        }
        let (firecracker, level) = self.ancestors()?;
        // The exchange is atomic only within one subvolume and mount. Check
        // before making anything, or once a level is found when opening.
        let in_place = || {
            let own = level_of(&sandbox)?;
            if own.dev != level.dev || own.mount != level.mount {
                return Err(unsupported(
                    "the sandbox cache isn't in the namespace's subvolume and mount",
                ));
            }
            Ok(())
        };
        if create {
            in_place()?;
        }
        let Some((root, root_level)) = self.private(
            &firecracker,
            level,
            NODE_MANAGER_ATTEMPT_DIR_NAME.as_ref(),
            create,
        )?
        else {
            return Ok(AttemptDirs {
                sandbox,
                attempts: None,
            });
        };
        let id = sandbox_id.to_string();
        // Each private level is on its parent's filesystem and mount.
        let attempts = self
            .private(&root, root_level, id.as_ref(), create)?
            .map(|(attempts, _)| attempts);
        if let Some(attempts) = attempts.as_ref() {
            in_place()?;
            refuse_newer_records(attempts)?;
        }
        Ok(AttemptDirs { sandbox, attempts })
    }

    /// `top` and `top/firecracker`, each owned by `owner` and not renamable
    /// by anyone else, with the second on the first's filesystem and mount.
    fn ancestors(&self) -> Result<(File, Level), Status> {
        let top = trusted_paths::open_directory(&self.top)?;
        self.require_ancestor(&top)?;
        let top_level = level_of(&top)?;
        let firecracker = open_child(&top, FIRECRACKER.as_ref())?
            .ok_or_else(|| unsupported("firecracker cache directory is absent"))?;
        self.require_ancestor(&firecracker)?;
        let level = same_place(top_level, &firecracker)?;
        Ok((firecracker, level))
    }

    fn require_ancestor(&self, directory: &File) -> Result<(), Status> {
        let metadata = directory.metadata().map_err(artifact_fs::error)?;
        let shared = metadata.mode() & 0o022 != 0;
        let sticky = metadata.mode() & 0o1000 != 0;
        if metadata.uid() != self.owner || (shared && !sticky) {
            return Err(unsupported("an ancestor can be renamed by a non-root user"));
        }
        Ok(())
    }

    /// A private level: a plain directory owned by `owner`, permission bits
    /// exactly `0700`, on its parent's filesystem and mount. With `create`, it's made
    /// when absent. Anything else at the name is refused, never replaced.
    fn private(
        &self,
        parent: &File,
        parent_level: Level,
        name: &OsStr,
        create: bool,
    ) -> Result<Option<(File, Level)>, Status> {
        if create {
            match mkdirat(parent, name, Mode::S_IRWXU) {
                Ok(()) | Err(nix::errno::Errno::EEXIST) => {}
                Err(error) => return Err(artifact_fs::error(error)),
            }
        }
        let Some(directory) = open_child(parent, name)? else {
            return Ok(None);
        };
        let metadata = directory.metadata().map_err(artifact_fs::error)?;
        if metadata.uid() != self.owner || metadata.mode() & 0o777 != PRIVATE_MODE {
            return Err(unsupported(format!(
                "{} isn't a private node-manager directory",
                name.to_string_lossy()
            )));
        }
        let level = same_place(parent_level, &directory)?;
        if create {
            parent.sync_all().map_err(artifact_fs::error)?;
        }
        Ok(Some((directory, level)))
    }
}

/// `name` under `parent`, without following a symlink, or `None` if absent.
fn open_child(parent: &File, name: &OsStr) -> Result<Option<File>, Status> {
    match artifact_fs::directory(parent, name) {
        Ok(directory) => Ok(Some(directory)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(unsupported(format!("{}: {error}", name.to_string_lossy()))),
    }
}

/// A child must be a plain directory on its parent's filesystem and mount:
/// a subvolume root reports its own device, and a bind mount its own mount.
fn same_place(parent: Level, child: &File) -> Result<Level, Status> {
    let level = level_of(child)?;
    if level.dev != parent.dev || level.mount != parent.mount {
        return Err(unsupported(
            "a level is a separate subvolume, filesystem or mount",
        ));
    }
    Ok(level)
}

#[cfg(target_os = "linux")]
fn level_of(directory: &File) -> Result<Level, Status> {
    use rustix::fs::{AtFlags, StatxFlags, statx};
    let stat = statx(directory, "", AtFlags::EMPTY_PATH, StatxFlags::MNT_ID)
        .map_err(|error| artifact_fs::error(std::io::Error::from(error)))?;
    if stat.stx_mask & StatxFlags::MNT_ID.bits() == 0 {
        return Err(unsupported("the kernel doesn't report mount ids"));
    }
    Ok(Level {
        dev: rustix::fs::makedev(stat.stx_dev_major, stat.stx_dev_minor),
        mount: stat.stx_mnt_id,
    })
}

/// Mount identity is Linux-only. Elsewhere, only the device is compared.
#[cfg(not(target_os = "linux"))]
fn level_of(directory: &File) -> Result<Level, Status> {
    let metadata = directory.metadata().map_err(artifact_fs::error)?;
    Ok(Level {
        dev: metadata.dev(),
        mount: 0,
    })
}

/// The mount id of `name` in `parent`, without following a symlink. A mount
/// point reports the mount on it.
#[cfg(target_os = "linux")]
fn entry_mount(parent: &File, name: &OsStr) -> Result<u64, Status> {
    use rustix::fs::{AtFlags, StatxFlags, statx};
    let stat =
        statx(parent, name, AtFlags::SYMLINK_NOFOLLOW, StatxFlags::MNT_ID).map_err(|error| {
            match error {
                rustix::io::Errno::NOENT => {
                    Status::not_found(format!("{} doesn't exist", name.to_string_lossy()))
                }
                error => artifact_fs::error(std::io::Error::from(error)),
            }
        })?;
    if stat.stx_mask & StatxFlags::MNT_ID.bits() == 0 {
        return Err(unsupported("the kernel doesn't report mount ids"));
    }
    Ok(stat.stx_mnt_id)
}

#[cfg(not(target_os = "linux"))]
fn entry_mount(_parent: &File, _name: &OsStr) -> Result<u64, Status> {
    Ok(0)
}

/// Remove `sandbox`'s namespace directory and every attempt disk in it, as
/// sandbox cleanup removes its cache directory. A namespace that was never
/// made, or has no level for `sandbox`, is an idempotent absence. The level
/// is verified like any other open first, so an unexpected mount, subvolume
/// or loosened directory there is refused rather than emptied.
pub(super) fn remove_sandbox(root: &AttemptRoot, sandbox: &SandboxId) -> Result<bool, Status> {
    let Some(namespace) = removable(root, sandbox)? else {
        return Ok(false);
    };
    artifact_fs::remove_at(&namespace, sandbox.to_string().as_ref())
}

/// Fails unless [`remove_sandbox`] would find `sandbox`'s level, if any,
/// removable. It changes nothing, so cleanup checks it before anything the
/// level's disks depend on is gone.
pub(super) fn check_removable(root: &AttemptRoot, sandbox: &SandboxId) -> Result<(), Status> {
    removable(root, sandbox).map(drop)
}

/// The namespace root holding `sandbox`'s level, once every check removal
/// needs has passed, or `None` when there's no level.
fn removable(root: &AttemptRoot, sandbox: &SandboxId) -> Result<Option<File>, Status> {
    if !root.root_made(sandbox)? {
        return Ok(None);
    }
    let Some((namespace, level)) = root.open_root()? else {
        return Ok(None);
    };
    let id = sandbox.to_string();
    let Some((attempts, attempts_level)) = root.private(&namespace, level, id.as_ref(), false)?
    else {
        return Ok(None);
    };
    refuse_newer_records(&attempts)?;
    // Recursive removal empties a mounted directory before its unlink fails,
    // so no attempt disk may be a mount.
    for name in artifact_fs::entries(&attempts)? {
        if entry_mount(&attempts, &name)? != attempts_level.mount {
            return Err(unsupported(format!(
                "{} is a separate mount",
                name.to_string_lossy()
            )));
        }
    }
    Ok(Some(namespace))
}

#[cfg(test)]
mod tests;
