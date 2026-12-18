//! Test teardown for encrypted rootfs stacks. `dmsetup mknodes` makes the
//! composite's `/dev/mapper` node because no udev daemon runs, and `dmsetup
//! remove` then removes the device but not that node. A test records each
//! composite it opens and removes exactly those nodes once released.
#![cfg(target_os = "linux")]

use super::{composite_name, cow_mapper_name, dm_exists, loops_for_file};
use pplx_space_sandbox_model::SandboxId;
use std::collections::BTreeMap;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

const MAPPER_DIR: &str = "/dev/mapper";

/// The composite node each recorded sandbox's latest `prepare` made, by
/// name, as (dev, ino, rdev).
#[derive(Default)]
pub(crate) struct ReleasedNodes {
    created: BTreeMap<String, (u64, u64, u64)>,
}

impl ReleasedNodes {
    /// Record the node `prepare` returned while its device is live. A later
    /// `prepare` of the same sandbox replaces the record.
    pub(crate) fn record(&mut self, sandbox_id: &SandboxId, mapper_path: &Path) {
        let name = composite_name(sandbox_id);
        assert_eq!(mapper_path, Path::new(MAPPER_DIR).join(&name));
        let metadata =
            node(&name).unwrap_or_else(|| panic!("{} is missing", mapper_path.display()));
        assert!(
            metadata.file_type().is_block_device(),
            "{} isn't a block device",
            mapper_path.display()
        );
        self.created.insert(name, identity(&metadata));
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
            // Recheck right before the unlink: a reused name, a live device
            // or a different node is refused and kept.
            let current = node(name).map(|metadata| Node {
                block: metadata.file_type().is_block_device(),
                identity: identity(&metadata),
            });
            let live = dm_exists(name).await.unwrap();
            if decide(name, *created, current, live).unwrap() {
                std::fs::remove_file(Path::new(MAPPER_DIR).join(name)).unwrap();
            }
        }
        for sandbox_id in sandbox_ids {
            for name in names(sandbox_id) {
                assert!(node(&name).is_none(), "{MAPPER_DIR}/{name} remains");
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

#[derive(Clone, Copy, Debug)]
struct Node {
    block: bool,
    identity: (u64, u64, u64),
}

/// Whether to unlink `name`: only the recorded node, and only once its device
/// is gone. An absent node needs nothing; anything else is refused.
fn decide(
    name: &str,
    created: (u64, u64, u64),
    current: Option<Node>,
    live: bool,
) -> Result<bool, String> {
    if live {
        return Err(format!("{name} is a live dm device again"));
    }
    match current {
        None => Ok(false),
        Some(node) if node.block && node.identity == created => Ok(true),
        Some(node) => Err(format!(
            "{MAPPER_DIR}/{name} isn't the node this test created: {node:?}, recorded {created:?}"
        )),
    }
}

fn identity(metadata: &std::fs::Metadata) -> (u64, u64, u64) {
    (metadata.dev(), metadata.ino(), metadata.rdev())
}

fn names(sandbox_id: &SandboxId) -> [String; 4] {
    [
        composite_name(sandbox_id),
        cow_mapper_name(sandbox_id),
        format!("sbxroot-{sandbox_id}-fork-source"),
        format!("sbxroot-{sandbox_id}-fork-target"),
    ]
}

fn node(name: &str) -> Option<std::fs::Metadata> {
    let path: PathBuf = Path::new(MAPPER_DIR).join(name);
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) => Some(metadata),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("stat {}: {error}", path.display()),
    }
}

#[test]
fn only_the_recorded_released_node_is_removed() {
    let created = (1, 2, 253 << 8);
    let node = |block, identity| Some(Node { block, identity });
    assert_eq!(decide("n", created, None, false), Ok(false));
    assert_eq!(decide("n", created, node(true, created), false), Ok(true));
    // Reused concurrently: a live device, another rdev or inode, or not a block node.
    decide("n", created, node(true, created), true).unwrap_err();
    decide("n", created, None, true).unwrap_err();
    decide("n", created, node(true, (1, 2, (253 << 8) + 1)), false).unwrap_err();
    decide("n", created, node(true, (1, 3, 253 << 8)), false).unwrap_err();
    decide("n", created, node(false, created), false).unwrap_err();
}
