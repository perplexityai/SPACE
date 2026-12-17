//! Encrypted attempt disks. CreateBtrfsSnapshot clones an encrypted
//! `instance/` directly, so the clone holds its own `rootfs.ext4` origin and
//! `cow.luks` COW and its lineage names `instance/`. PrepareEncryptedAttemptRootfs
//! builds the sandbox's one composite over that clone instead of `instance/`,
//! which then isn't opened or changed until CommitAttemptDisk.
//!
//! A composite is identified by what its loops read, not by any path: the
//! origin loop's backing file and the COW crypt device's loop backing file,
//! each as `(st_dev, st_ino)`. Every subvolume has its own `st_dev`, so a
//! composite over `instance/` never passes for one over the clone. The same
//! identity lets the jail's bound mapper node stand for the origin file it
//! boots from, which is what commit, adopt and delete compare against.
use std::fs::File;
use std::path::{Path, PathBuf};

use pplx_space_sandbox_model::SandboxId;
use tonic::{Request, Response, Status};

use super::commit_exchange::{self, FileIdentity};
use super::launch_source::{self, AttemptDisk, CloneDisk};
use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService, trusted_paths};
use crate::proto::{PrepareEncryptedRootfsRequest, PrepareEncryptedRootfsResponse};

const ROOTFS: &str = "rootfs.ext4";
const COW: &str = super::encrypted_volumes::ROOTFS_COW_FILE;

/// What an encrypted composite reads: its origin and its COW's backing file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Backings {
    pub(super) origin: FileIdentity,
    pub(super) cow: FileIdentity,
}

impl Backings {
    /// Whether both backings are `directory`'s own disk files.
    pub(super) fn of(&self, directory: &File) -> Result<bool, Status> {
        Ok(
            commit_exchange::file_identity(directory, ROOTFS)? == Some(self.origin)
                && commit_exchange::file_identity(directory, COW)? == Some(self.cow),
        )
    }
}

/// The backings of the encrypted composite whose device number is `rdev`,
/// read from sysfs: a `sbxroot-*` snapshot over one loop and its `-cow`
/// crypt device, which is over one loop. `None` for any other device,
/// including a warm-pool composite, whose COW is a bare loop.
pub(super) fn composite_backings(rdev: u64) -> std::io::Result<Option<Backings>> {
    #[cfg(target_os = "linux")]
    {
        let composite = sysfs_device(rdev);
        let Some(name) = dm_name(&composite)? else {
            return Ok(None);
        };
        if !name.starts_with("sbxroot-") {
            return Ok(None);
        }
        let cow_name = format!("{name}-cow");
        let (mut origin, mut crypt) = (Vec::new(), Vec::new());
        for slave in slaves(&composite)? {
            let device = Path::new("/sys/class/block").join(&slave);
            match dm_name(&device)? {
                Some(name) if name == cow_name => crypt.push(device),
                Some(_) => return Ok(None),
                None => origin.push(slave),
            }
        }
        let ([origin], [crypt]) = (origin.as_slice(), crypt.as_slice()) else {
            return Ok(None);
        };
        Ok(match (loop_backing(origin)?, crypt_backing(crypt)?) {
            (Some(origin), Some(cow)) => Some(Backings { origin, cow }),
            _ => None,
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = rdev;
        Ok(None)
    }
}

/// The file a crypt device reads through its one loop, or `None` for any
/// other shape.
#[cfg(target_os = "linux")]
fn crypt_backing(crypt: &Path) -> std::io::Result<Option<FileIdentity>> {
    match slaves(crypt)?.as_slice() {
        [cow] => loop_backing(cow),
        _ => Ok(None),
    }
}

#[cfg(target_os = "linux")]
fn loop_backing(name: &str) -> std::io::Result<Option<FileIdentity>> {
    if !name.starts_with("loop") {
        return Ok(None);
    }
    crate::device_backing::loop_backing(&Path::new("/dev").join(name))
}

#[cfg(target_os = "linux")]
fn sysfs_device(rdev: u64) -> PathBuf {
    let (major, minor) = (nix::sys::stat::major(rdev), nix::sys::stat::minor(rdev));
    PathBuf::from(format!("/sys/dev/block/{major}:{minor}"))
}

#[cfg(target_os = "linux")]
fn dm_name(device: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(device.join("dm/name")) {
        Ok(name) => Ok(Some(name.trim().to_owned())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
fn slaves(device: &Path) -> std::io::Result<Vec<String>> {
    std::fs::read_dir(device.join("slaves"))?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect()
}

/// What a jail's bound rootfs boots from. A bound encrypted composite stands
/// for its origin file, so it compares equal to the `rootfs.ext4` it reads;
/// anything else is its own identity, as before.
pub(super) fn booted_identity(stat: &nix::sys::stat::FileStat) -> Result<FileIdentity, Status> {
    let own = (stat.st_dev, stat.st_ino);
    #[cfg(target_os = "linux")]
    if stat.st_mode & libc::S_IFMT == libc::S_IFBLK
        && let Some(backings) =
            composite_backings(stat.st_rdev).map_err(super::artifact_fs::error)?
    {
        return Ok(backings.origin);
    }
    Ok(own)
}

/// The live composite's backings: `None` when there's no composite, and an
/// error when one exists in a shape that can't be read.
fn live_backings(sandbox_id: &SandboxId) -> Result<Option<Backings>, Status> {
    match live_composite(sandbox_id)? {
        LiveComposite::Absent => Ok(None),
        LiveComposite::Encrypted(backings) => Ok(Some(backings)),
        LiveComposite::Unidentified => Err(Status::failed_precondition(format!(
            "/dev/mapper/sbxroot-{sandbox_id} isn't an encrypted composite whose disks can be identified"
        ))),
    }
}

/// What, if anything, is live under this sandbox's composite name.
enum LiveComposite {
    Absent,
    Encrypted(Backings),
    /// Live but not encrypted-shaped, such as a pool's plaintext stack,
    /// which never reads an encrypted attempt clone.
    Unidentified,
}

fn live_composite(sandbox_id: &SandboxId) -> Result<LiveComposite, Status> {
    let name = format!("sbxroot-{sandbox_id}");
    let Some(rdev) = dm_device_named(&name).map_err(super::artifact_fs::error)? else {
        return Ok(LiveComposite::Absent);
    };
    Ok(
        match composite_backings(rdev).map_err(super::artifact_fs::error)? {
            Some(backings) => LiveComposite::Encrypted(backings),
            None => LiveComposite::Unidentified,
        },
    )
}

/// The device number of the live device-mapper device named `name`, read
/// from sysfs, not `/dev/mapper`: a node can be missing while the device is
/// live, or name another device once its number is reused. An unreadable
/// entry is an error, not an absence. Only device-mapper devices have a dm/name.
fn dm_device_named(name: &str) -> std::io::Result<Option<u64>> {
    dm_device_named_in(Path::new("/sys/class/block"), name)
}

fn dm_device_named_in(class_block: &Path, name: &str) -> std::io::Result<Option<u64>> {
    #[cfg(target_os = "linux")]
    {
        for entry in std::fs::read_dir(class_block)? {
            let device = entry?.path();
            if dm_name(&device)?.as_deref() != Some(name) {
                continue;
            }
            let dev = std::fs::read_to_string(device.join("dev"))?;
            let number = |part: &str| part.parse().ok();
            let (major, minor) = (dev.trim().split_once(':'))
                .and_then(|(major, minor)| Some((number(major)?, number(minor)?)))
                .ok_or_else(|| std::io::Error::other(format!("unreadable dev {dev:?}")))?;
            return Ok(Some(nix::sys::stat::makedev(major, minor)));
        }
        Ok(None)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (class_block, name);
        Ok(None)
    }
}

/// The attempt disk a PrepareEncryptedRootfsRequest names. The old RPC
/// refuses one, because a node-manager that predates the field drops it and
/// builds over `instance/`; only the attempt RPC, which such a node doesn't
/// serve, takes it.
pub(super) fn requested_disk(
    sandbox_id: &SandboxId,
    req: &PrepareEncryptedRootfsRequest,
    attempt_rpc: bool,
) -> Result<Option<AttemptDisk>, Status> {
    match (attempt_rpc, req.launch_disk_source.as_ref()) {
        (false, None) => Ok(None),
        (false, Some(_)) => Err(Status::failed_precondition(
            "PrepareEncryptedRootfs builds over instance/; use PrepareEncryptedAttemptRootfs for an attempt disk",
        )),
        (true, None) => Err(Status::invalid_argument("launch_disk_source is required")),
        (true, Some(_)) if req.fork_source.is_some() => Err(Status::invalid_argument(
            "an attempt disk can't take a fork source",
        )),
        (true, Some(source)) => AttemptDisk::from_source(&sandbox_id.to_string(), source).map(Some),
    }
}

/// Pin the pending clone the composite will be built over. `staged` says a
/// restore COW is about to replace the clone's COW.
pub(super) async fn open_clone(disk: AttemptDisk, staged: bool) -> Result<File, Status> {
    tokio::task::spawn_blocking(move || {
        let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
        let clone =
            launch_source::open_pending_clone_as(&sandbox, &disk, CloneDisk::Encrypted { staged })?;
        launch_source::refuse_other_trial_clones(&sandbox, &disk)?;
        Ok(clone)
    })
    .await
    .map_err(|error| Status::internal(format!("attempt disk check failed: {error}")))?
}

/// Stage a restore COW into the pinned clone's descriptor. A cache peer can
/// rename entries in the sandbox directory, so a pathname here could name
/// instance/ by the time it's written, and E0's COW would be replaced. A live
/// stack wins, as on the E0 path: nothing's staged under a running COW, and
/// the build's re-entry check then requires that stack to be over the clone.
/// Liveness is the kernel's device-mapper table, not the mapper node, which
/// can be missing or stale while the stack still holds its COW.
pub(super) async fn stage_restore_cow(
    sandbox_id: SandboxId,
    clone: &File,
    source: PathBuf,
) -> Result<(), Status> {
    let composite = format!("sbxroot-{sandbox_id}");
    if crate::rootfs_dmcrypt::dm_exists(&composite)
        .await
        .map_err(|error| Status::unavailable(format!("check {composite}: {error}")))?
    {
        return Ok(());
    }
    let clone = clone.try_clone().map_err(super::artifact_fs::error)?;
    tokio::task::spawn_blocking(move || {
        let root = PathBuf::from(pplx_space_host_layout::paths::sandbox_cache_dir(
            &sandbox_id.to_string(),
        ));
        crate::contained_copy::stage_disk_file_into(&root, &source, &clone, COW.as_ref())
            .map(drop)
            .map_err(|error| match error {
                error @ crate::contained_copy::ContainedCopyError::Escape { .. } => {
                    Status::invalid_argument(error.to_string())
                }
                error => Status::internal(format!("stage restore COW: {error}")),
            })
    })
    .await
    .map_err(|error| Status::internal(format!("restore COW staging task: {error}")))?
}

/// After a build, the composite must read the pinned clone's own files. A
/// mismatch means a name changed under the build, so the stack is torn down.
pub(super) async fn require_built_over(
    sandbox_id: SandboxId,
    clone: File,
    origin_path: &Path,
) -> Result<(), Status> {
    let over_clone = tokio::task::spawn_blocking(move || {
        live_backings(&sandbox_id)?.map_or(Ok(false), |backings| backings.of(&clone))
    })
    .await
    .map_err(|error| Status::internal(format!("attempt composite check failed: {error}")))
    .and_then(|checked| checked);
    if let Ok(true) = over_clone {
        return Ok(());
    }
    if let Err(error) = crate::rootfs_dmcrypt::release(&sandbox_id, origin_path).await {
        tracing::warn!(%sandbox_id, %error, "attempt composite unwind failed");
    }
    over_clone?;
    Err(Status::failed_precondition(
        "the encrypted composite isn't over this attempt disk",
    ))
}

/// Launch's bind source for an encrypted attempt: the opened device must be
/// the composite over this attempt's pending clone. The check reads the
/// opened device's number and the pinned clone, so the bound node is the one
/// checked.
pub(super) fn open_clone_device(device: &str, disk: &AttemptDisk) -> Result<File, Status> {
    let sandbox = trusted_paths::open_directory(disk.sandbox_dir().as_ref())?;
    open_clone_device_in(&sandbox, device, disk)
}

pub(super) fn open_clone_device_in(
    sandbox: &File,
    device: &str,
    disk: &AttemptDisk,
) -> Result<File, Status> {
    use std::os::unix::fs::MetadataExt;
    let file = trusted_paths::open_rootfs_device(Path::new(device))?;
    let clone = launch_source::open_pending_clone_as(
        sandbox,
        disk,
        CloneDisk::Encrypted { staged: false },
    )?;
    launch_source::refuse_other_trial_clones(sandbox, disk)?;
    let rdev = file.metadata().map_err(super::artifact_fs::error)?.rdev();
    let name = format!("sbxroot-{}", disk.sandbox_id());
    if dm_device_named(&name).map_err(super::artifact_fs::error)? != Some(rdev) {
        return Err(Status::failed_precondition(format!(
            "the rootfs device isn't this sandbox's live composite {name}"
        )));
    }
    match composite_backings(rdev).map_err(super::artifact_fs::error)? {
        Some(backings) if backings.of(&clone)? => Ok(file),
        _ => Err(Status::failed_precondition(
            "the rootfs device isn't the composite over this attempt disk",
        )),
    }
}

/// Whether DeleteBtrfsSnapshot must close the composite before deleting
/// `clone_dir`: only when the composite reads that clone and no VM boots
/// from it. A running VM's clone is refused. A stack that isn't encrypted,
/// such as a pool's, leaves the delete as it was.
pub(super) fn composite_to_close(sandbox_id: &SandboxId, clone_dir: &Path) -> Result<bool, Status> {
    let clone = match trusted_paths::open_directory(clone_dir) {
        Ok(clone) => clone,
        Err(error) if error.code() == tonic::Code::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let backings = match live_composite(sandbox_id)? {
        LiveComposite::Encrypted(backings) => backings,
        LiveComposite::Absent => return lone_crypt_over(sandbox_id, &clone),
        LiveComposite::Unidentified => return Ok(false),
    };
    if !backings.of(&clone)? {
        return Ok(false);
    }
    if commit_exchange::jail_rootfs(&sandbox_id.to_string())? == Some(backings.origin) {
        return Err(Status::failed_precondition(
            "the running VM boots from this attempt disk",
        ));
    }
    Ok(true)
}

/// A build that stopped before making the composite leaves the COW's crypt
/// device holding the clone's `cow.luks`, so it's closed with that clone.
fn lone_crypt_over(sandbox_id: &SandboxId, clone: &File) -> Result<bool, Status> {
    let name = format!("sbxroot-{sandbox_id}-cow");
    let Some(rdev) = dm_device_named(&name).map_err(super::artifact_fs::error)? else {
        return Ok(false);
    };
    #[cfg(target_os = "linux")]
    let backing = crypt_backing(&sysfs_device(rdev)).map_err(super::artifact_fs::error)?;
    #[cfg(not(target_os = "linux"))]
    let backing: Option<FileIdentity> = {
        let _ = rdev;
        None
    };
    match backing {
        Some(backing) => Ok(Some(backing) == commit_exchange::file_identity(clone, COW)?),
        None => Err(Status::failed_precondition(format!(
            "/dev/mapper/{name} doesn't read one identifiable file"
        ))),
    }
}

/// A composite over the clone's origin must write the clone's `cow.luks`:
/// one renamed over it after the build holds none of the trial's writes.
pub(super) fn require_booted_cow(sandbox_id: &SandboxId, clone: &File) -> Result<(), Status> {
    match live_composite(sandbox_id)? {
        LiveComposite::Encrypted(backings)
            if Some(backings.origin) == commit_exchange::file_identity(clone, ROOTFS)?
                && !backings.of(clone)? =>
        {
            Err(Status::failed_precondition(
                "the running VM doesn't write this attempt disk's COW",
            ))
        }
        _ => Ok(()),
    }
}

impl NodeManagerService {
    pub(super) async fn prepare_encrypted_attempt_rootfs(
        &self,
        request: Request<PrepareEncryptedRootfsRequest>,
    ) -> Result<Response<PrepareEncryptedRootfsResponse>, Status> {
        self.authorize_peer(
            &request,
            "PrepareEncryptedAttemptRootfs",
            ALLOW_NODE_ADMIN_OR_SBXMGR,
        )?;
        self.attempt_disk_gate.require_open(true)?;
        let sandbox_id = super::encrypted_volumes::parse_sandbox_id(&request.get_ref().sandbox_id)?;
        let service = self.clone();
        self.run_owned_device_operation(
            &sandbox_id.to_string(),
            crate::lifecycle_limiter::LifecycleMethod::PrepareSandbox,
            async move {
                service
                    .prepare_encrypted_rootfs_inner(sandbox_id, request.into_inner(), true)
                    .await
            },
        )
        .await
    }

    /// Close the composite over an attempt clone before DeleteBtrfsSnapshot
    /// removes it, so no device stack outlives the files it reads.
    pub(super) async fn close_attempt_composite(
        &self,
        sandbox_id: &str,
        snapshot_path: &str,
    ) -> Result<(), Status> {
        let sandbox_id = super::encrypted_volumes::parse_sandbox_id(sandbox_id)?;
        let _device = self
            .sandbox_device_stack_lock(&sandbox_id)
            .await
            .lock_owned()
            .await;
        let clone_dir = PathBuf::from(snapshot_path);
        let checked = clone_dir.clone();
        let close = self
            .off_runtime("check attempt composite", move || {
                composite_to_close(&sandbox_id, &checked)
            })
            .await?;
        if close {
            crate::rootfs_dmcrypt::release(&sandbox_id, &clone_dir.join(ROOTFS))
                .await
                .map_err(|error| {
                    Status::unavailable(format!("close attempt composite: {error}"))
                })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
