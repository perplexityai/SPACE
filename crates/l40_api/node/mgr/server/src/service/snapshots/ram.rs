//! Firecracker advances the same inode on each Diff. Never rotate that
//! inode on export: a failed publication has already consumed dirty bits.
use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use pplx_space_host_layout::identities::gids;
use tonic::Status;
use uuid::Uuid;

use crate::btrfs;
use crate::service::{
    artifact_fs::{self, error},
    trusted_paths,
};

pub(in crate::service) fn workspace(jail: &Path) -> PathBuf {
    jail.with_file_name(".fc-ram")
}

fn private_root(jail: &Path) -> Result<File, Status> {
    let root = trusted_paths::create_directory(&workspace(jail))?;
    let metadata = root.metadata().map_err(error)?;
    if metadata.uid() != 0 || metadata.mode() & 0o077 != 0 {
        return Err(error("RAM workspace must be private to root"));
    }
    Ok(root)
}

pub(super) fn restore(source: &File, jail: &Path) -> Result<File, Status> {
    let root = private_root(jail)?;
    // Never replace a possibly mapped base. Only a fresh jail after bind
    // teardown may retry a load whose outcome was uncertain.
    btrfs::snapshot(source, &root, "live".as_ref(), false).map_err(error)?;
    let live = artifact_fs::directory(&root, "live".as_ref()).map_err(error)?;
    trusted_paths::reown(&live, 0)?;
    trusted_paths::set_permissions(&live, None, 0o700)?;
    Ok(live)
}

/// Snapshot before validating the worker's input: no subsequent source
/// rename, write or deletion can change the bytes named in a queued job.
pub(in crate::service) fn stage(source: &File, root: &File, id: Uuid) -> Result<(), Status> {
    let name = id.to_string();
    btrfs::snapshot(source, root, name.as_ref(), true).map_err(error)?;
    let lease = artifact_fs::directory(root, name.as_ref()).map_err(error)?;
    trusted_paths::open_regular_file(&lease, "memory".as_ref())?;
    root.sync_all().map_err(error)
}

pub(super) fn export(jail: &Path, dest: &Path) -> Result<Option<File>, Status> {
    let directory = trusted_paths::open_directory(jail)?;
    if !btrfs::is_on_btrfs(&directory).map_err(error)? {
        return Ok(None);
    }
    let root = private_root(jail)?;
    let mounted = trusted_paths::open_regular_file(&directory, "memory".as_ref())?;
    let (parent, name) = artifact_fs::parent(dest)?;
    artifact_fs::remove_at(&root, "export".as_ref())?;
    match artifact_fs::directory(&root, "live".as_ref()) {
        Ok(live) => {
            let memory = trusted_paths::open_regular_file(&live, "memory".as_ref())?;
            let a = mounted.metadata().map_err(error)?;
            let b = memory.metadata().map_err(error)?;
            if (a.dev(), a.ino()) != (b.dev(), b.ino())
                || artifact_fs::entries(&live)? != ["memory"]
            {
                return Err(error("RAM workspace does not match the live Diff base"));
            }
            btrfs::snapshot(&live, &root, "export".as_ref(), false).map_err(error)?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // Cold boots and legacy restores already have an ordinary file.
            // Pay the existing export once, without moving it onto restore.
            btrfs::create(&root, "export".as_ref()).map_err(error)?;
            let fork = artifact_fs::directory(&root, "export".as_ref()).map_err(error)?;
            crate::contained_copy::stage_open_file(&mounted, &fork, "memory".as_ref())
                .map_err(error)?;
        }
        Err(e) => return Err(error(e)),
    }
    let fork = artifact_fs::directory(&root, "export".as_ref()).map_err(error)?;
    let file = trusted_paths::open_regular_file(&fork, "memory".as_ref())?;
    trusted_paths::reown(&file, 0)?;
    trusted_paths::set_permissions(&file, Some(gids::SPACE_CACHE_RW), 0o660)?;
    // Atomic replacement refuses a nonempty attempt. Never clear the
    // publication directory to make a retry succeed.
    nix::fcntl::renameat(&root, "export", &parent, name).map_err(error)?;
    parent.sync_all().map_err(error)?;
    root.sync_all().map_err(error)?;
    Ok(Some(fork))
}
