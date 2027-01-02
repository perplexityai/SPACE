//! Test teardown for encrypted rootfs stacks. `dmsetup mknodes` makes the
//! composite's `/dev/mapper` node because no udev daemon runs, and `dmsetup
//! remove` then removes the device but not that node. A test records each
//! composite it opens and removes exactly those nodes once released.
//!
//! Names derive from the test's own fresh sandbox IDs, so no other writer is
//! expected. A stat and an unlink aren't atomic: the recheck refuses a node
//! replaced before it, not one replaced between the stat and the unlink.
#![cfg(target_os = "linux")]

use super::{composite_name, cow_mapper_name, dm_exists, loops_for_file};
use pplx_space_sandbox_model::SandboxId;
use std::collections::BTreeMap;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::Path;

const MAPPER_DIR: &str = "/dev/mapper";

/// File type, dev, ino and rdev of one node.
type Identity = (u32, u64, u64, u64);

/// The composite node each recorded sandbox's latest `prepare` made, by name.
#[derive(Default)]
pub(crate) struct ReleasedNodes {
    created: BTreeMap<String, Identity>,
}

impl ReleasedNodes {
    /// Record the node `prepare` returned while its device is live. A later
    /// `prepare` of the same sandbox replaces the record. Where udev runs,
    /// the node is its symlink to `/dev/dm-N`, which udev removes, so only a
    /// block node `dmsetup mknodes` made is recorded.
    pub(crate) fn record(&mut self, sandbox_id: &SandboxId, mapper_path: &Path) {
        let name = composite_name(sandbox_id);
        assert_eq!(mapper_path, Path::new(MAPPER_DIR).join(&name));
        let metadata =
            stat(mapper_path).unwrap_or_else(|| panic!("{} is missing", mapper_path.display()));
        let resolved = std::fs::metadata(mapper_path).unwrap();
        assert!(
            resolved.file_type().is_block_device(),
            "{} isn't a block device",
            mapper_path.display()
        );
        if metadata.file_type().is_symlink() {
            self.created.remove(&name);
        } else {
            self.created.insert(name, identity(&metadata));
        }
    }

    /// After every recorded stack is released, remove each node this test
    /// made and require that no device, node or loop of its stacks remains.
    pub(crate) async fn remove(self, sandbox_ids: &[SandboxId], backing: &[&Path]) {
        for sandbox_id in sandbox_ids {
            for name in names(sandbox_id) {
                assert!(
                    !dm_exists(&name).await.unwrap(),
                    "{name} is still a dm device"
                );
            }
        }
        for (name, created) in &self.created {
            let live = dm_exists(name).await.unwrap();
            remove_node(&Path::new(MAPPER_DIR).join(name), *created, live).unwrap();
        }
        for sandbox_id in sandbox_ids {
            for name in names(sandbox_id) {
                let path = Path::new(MAPPER_DIR).join(&name);
                assert!(stat(&path).is_none(), "{} remains", path.display());
            }
        }
        for file in backing {
            assert!(
                loops_for_file(file).await.unwrap().is_empty(),
                "a loop still backs {}",
                file.display()
            );
        }
    }
}

/// Unlink `path` only if it's still the recorded node and its device is gone,
/// statting after the device probe so a node replaced during it is kept.
fn remove_node(path: &Path, created: Identity, live: bool) -> Result<bool, String> {
    if live {
        return Err(format!("{} is a live dm device again", path.display()));
    }
    let Some(metadata) = stat(path) else {
        return Ok(false);
    };
    let current = identity(&metadata);
    if current != created {
        return Err(format!(
            "{} isn't the node this test created: {current:?}, recorded {created:?}",
            path.display()
        ));
    }
    std::fs::remove_file(path).map_err(|error| format!("remove {}: {error}", path.display()))?;
    Ok(true)
}

fn identity(metadata: &std::fs::Metadata) -> Identity {
    (
        metadata.mode() & libc::S_IFMT,
        metadata.dev(),
        metadata.ino(),
        metadata.rdev(),
    )
}

fn names(sandbox_id: &SandboxId) -> [String; 4] {
    [
        composite_name(sandbox_id),
        cow_mapper_name(sandbox_id),
        format!("sbxroot-{sandbox_id}-fork-source"),
        format!("sbxroot-{sandbox_id}-fork-target"),
    ]
}

fn stat(path: &Path) -> Option<std::fs::Metadata> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("stat {}: {error}", path.display()),
    }
}

#[tokio::test]
async fn a_node_replaced_during_the_live_probe_is_kept() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("node");
    std::fs::write(&path, b"created").unwrap();
    let created = identity(&stat(&path).unwrap());
    // The replacement lands while the probe runs; allocating it before the
    // rename keeps its inode distinct from the recorded one.
    let live = async {
        let replacement = temp.path().join("replacement");
        std::fs::write(&replacement, b"replacement").unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        false
    }
    .await;
    remove_node(&path, created, live).unwrap_err();
    assert_eq!(std::fs::read(&path).unwrap(), b"replacement");

    // A live device or another kind of node is kept too.
    let replacement = identity(&stat(&path).unwrap());
    remove_node(&path, replacement, true).unwrap_err();
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    remove_node(&path, replacement, false).unwrap_err();
    assert!(path.is_dir());
    std::fs::remove_dir(&path).unwrap();

    // The recorded node itself is removed, and an absent one needs nothing.
    std::fs::write(&path, b"created").unwrap();
    let created = identity(&stat(&path).unwrap());
    assert_eq!(remove_node(&path, created, false), Ok(true));
    assert!(stat(&path).is_none());
    assert_eq!(remove_node(&path, created, false), Ok(false));
}
