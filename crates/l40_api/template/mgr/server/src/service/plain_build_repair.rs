//! Replacing a plain build dir that a lookup finds on a btrfs template cache.
//!
//! On a btrfs cache a build dir is a btrfs subvolume: btrfs-send restores on
//! the node receive against it as their parent, and node-manager refuses a
//! parent that isn't one. A build that was installed there as a plain
//! directory, as a pull that fell back after a failed subvolume create left
//! one, stays cached and served as ready, and every btrfs-send restore of its
//! digest on the node fails until something replaces it. A lookup that finds
//! one replaces it with a fresh pull of the same digest, but only when that is
//! safe:
//!
//! - The cluster still has the digest's release with storage locations, so
//!   the pull that replaces it can succeed. An imported build, which lands as
//!   a plain directory by design, has no release to pull and is kept.
//! - No pull, import, delete or recovery check holds the digest.
//! - No sandbox depends on the digest, as sandbox-manager reports it: the
//!   check eviction and `DeleteTemplateBuild` make before removing a build.
//!   A build a sandbox depends on, or one sandbox-manager can't vouch for,
//!   stays in place and is served as before.
//!
//! The build's row goes before its dir, so a concurrent lookup misses and
//! pulls rather than being handed a dir mid-removal. Its content is the same
//! digest the pull writes back, so a sandbox that read the old dir never
//! sees different bytes under its name.
//!
//! A build that's kept is tried again at most once per
//! [`PLAIN_BUILD_REPAIR_INTERVAL`], so one that can't be replaced costs a
//! release lookup per interval rather than per lookup.

use super::*;

use crate::metrics::PlainBuildRepairOutcome;
use crate::volume::CacheFilesystem;

/// How long a plain build dir that couldn't be replaced is served before a
/// lookup tries again.
pub(super) const PLAIN_BUILD_REPAIR_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(300);

/// A cached build a lookup found as a plain directory on a btrfs cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PlainBuild {
    pub(super) content_hash: String,
    pub(super) partition: TemplateCachePartition,
}

impl TemplateManagerService {
    /// The build at `template_dir` when it is a plain directory on a cache
    /// that's positively btrfs and a lookup is due to try replacing it.
    /// `None` for a subvolume, a cache that isn't btrfs or can't be read,
    /// and a plain build tried within [`PLAIN_BUILD_REPAIR_INTERVAL`].
    pub(super) async fn plain_build_due_for_repair(
        &self,
        name: &str,
        template_dir: &str,
    ) -> Option<PlainBuild> {
        let dir = PathBuf::from(template_dir);
        let build_dir_name = dir.file_name()?.to_str()?.to_string();
        let (content_hash, partition) =
            TemplateCachePartition::parse_build_dir_name(&build_dir_name)?;
        let build = PlainBuild {
            content_hash: content_hash.to_string(),
            partition,
        };
        if !self.is_plain_build_on_btrfs(dir).await {
            return None;
        }
        let key = (name.to_string(), build_dir_name);
        let now = std::time::Instant::now();
        let mut tried = self
            .plain_build_repairs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match tried.get(&key) {
            Some(last) if now.duration_since(*last) < PLAIN_BUILD_REPAIR_INTERVAL => {
                crate::metrics::plain_build_repair(name, PlainBuildRepairOutcome::RecentlyTried);
                None
            }
            _ => {
                tried.insert(key, now);
                Some(build)
            }
        }
    }

    async fn is_plain_build_on_btrfs(&self, dir: PathBuf) -> bool {
        let cache_filesystem = self.cache_filesystem;
        tokio::task::spawn_blocking(move || {
            !pplx_space_btrfs::is_subvolume(&dir)
                && dir
                    .parent()
                    .is_some_and(|parent| cache_filesystem(parent) == CacheFilesystem::Btrfs)
        })
        .await
        .unwrap_or(false)
    }

    /// Remove plain build `build` of `name` so the lookup's pull replaces it
    /// as a subvolume, or say why it stays. See the module docs.
    pub(super) async fn remove_plain_build(
        &self,
        name: &str,
        build: &PlainBuild,
    ) -> Result<(), PlainBuildRepairOutcome> {
        let PlainBuild {
            content_hash,
            partition,
        } = build;
        let partition = *partition;
        let Some(_claim) = self.volume_puller.try_claim_digest(name, content_hash) else {
            return Err(PlainBuildRepairOutcome::Busy);
        };
        // Under the claim no pull or delete of the digest runs, so what's on
        // disk now is what gets removed.
        let dir = build_artifacts_dir(&self.artifact_store.root, name, content_hash, partition);
        if !self.is_plain_build_on_btrfs(dir.clone()).await {
            // Replaced or removed since the lookup read it; the pull finds
            // whatever is there now.
            return Ok(());
        }
        if let Some(reason) = self
            .dependent_sandbox_check()
            .keeps(name, content_hash)
            .await
        {
            tracing::warn!(
                template = name,
                content_hash = %content_hash,
                cache_partition = %partition,
                dir = %dir.display(),
                %reason,
                "keeping a plain build dir on a btrfs template cache; btrfs-send restores of \
                 its digest on this node fail until it can be replaced"
            );
            return Err(PlainBuildRepairOutcome::DependentSandboxes);
        }
        let db = self.db.clone();
        let (n, h) = (name.to_string(), content_hash.clone());
        let row_deleted = tokio::task::spawn_blocking(move || {
            let conn = db
                .lock()
                .map_err(|_| "template DB mutex poisoned".to_string())?;
            crate::db::delete_build(&conn, &n, &h, partition).map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|deleted| deleted);
        if let Err(error) = row_deleted {
            tracing::warn!(
                template = name,
                content_hash = %content_hash,
                %error,
                "could not drop the row of a plain build dir on a btrfs template cache"
            );
            return Err(PlainBuildRepairOutcome::RemoveFailed);
        }
        crate::node_state_sync::mark_template_dirty(&self.db, name);
        let nodemgr_deadline =
            tokio::time::Instant::now() + super::lookup::NODEMGR_SUBVOLUME_DELETE_TIMEOUT;
        if let Err(status) = self
            .remove_build_artifacts_subvolume_aware(
                name,
                &partition.build_dir_name(content_hash),
                nodemgr_deadline,
            )
            .await
        {
            // The row is gone, so the dir isn't served; pulls refuse it until
            // the GC tick's rowless check takes it, as for any rowless dir.
            tracing::warn!(
                template = name,
                content_hash = %content_hash,
                error = %status,
                "could not remove a plain build dir on a btrfs template cache"
            );
            return Err(PlainBuildRepairOutcome::RemoveFailed);
        }
        tracing::info!(
            template = name,
            content_hash = %content_hash,
            cache_partition = %partition,
            dir = %dir.display(),
            "removed a plain build dir on a btrfs template cache; pulling it again as a subvolume"
        );
        Ok(())
    }
}
