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

/// The composite nodes one test created, by sandbox and device number.
#[derive(Default)]
pub(crate) struct ReleasedNodes {
    created: BTreeMap<String, Vec<u64>>,
}

impl ReleasedNodes {
    /// Record the node `prepare` returned while its device is live.
    pub(crate) fn record(&mut self, sandbox_id: &SandboxId, mapper_path: &Path) {
        let name = composite_name(sandbox_id);
        assert_eq!(mapper_path, Path::new(MAPPER_DIR).join(&name));
        let rdev = node(&name)
            .unwrap_or_else(|| panic!("{} is missing", mapper_path.display()))
            .rdev();
        self.created.entry(name).or_default().push(rdev);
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
        for (name, rdevs) in &self.created {
            let Some(metadata) = node(name) else { continue };
            assert!(
                metadata.file_type().is_block_device() && rdevs.contains(&metadata.rdev()),
                "{MAPPER_DIR}/{name} isn't a node this test created"
            );
            std::fs::remove_file(Path::new(MAPPER_DIR).join(name)).unwrap();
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
