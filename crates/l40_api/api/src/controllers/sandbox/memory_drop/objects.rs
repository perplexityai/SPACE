//! S3-backed [`MemoryDropObjects`] adapter for [`MemoryDrop::from_env`].

use std::sync::Arc;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use pplx_space_artifact_model::{SnapshotArtifact as SnapshotFile, StorageUri};
use pplx_space_snapshot_store::objects::{ObjectMeta, SnapshotObjects, SnapshotObjectsError};

use super::{
    MEMORY_DROP_ENABLED_VAR, MemoryDrop, MemoryDropObjects, MemoryDropObjectsError, StoredObject,
    object_key,
};

impl MemoryDrop {
    /// Construct a [`MemoryDrop`] backed by the snapshot object store when
    /// `SPACE_MEMORY_DROP_ENABLED=true`, honoring
    /// `SPACE_MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES` and
    /// `SPACE_MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS`.
    pub fn from_env() -> Option<Self> {
        pplx_space_env_vars::env_flag_var(MEMORY_DROP_ENABLED_VAR, false).then(|| {
            Self::new(Arc::new(S3MemoryDropObjects(SnapshotObjects::new())))
                .with_endpoint_policy(Self::endpoint_policy_from_env())
        })
    }

    /// Construct a [`RestoreMemoryDrop`] handle when `SPACE_MEMORY_DROP_ENABLED=true`.
    pub fn restore_from_env()
    -> Option<Arc<dyn pplx_space_substrate::runtime_upgrade::RestoreMemoryDrop>> {
        Self::from_env().map(|drop| {
            Arc::new(drop) as Arc<dyn pplx_space_substrate::runtime_upgrade::RestoreMemoryDrop>
        })
    }
}

/// Local newtype around [`SnapshotObjects`] so [`MemoryDropObjects`] can be
/// implemented in this crate.
struct S3MemoryDropObjects(SnapshotObjects);

fn objects_error(error: SnapshotObjectsError) -> MemoryDropObjectsError {
    MemoryDropObjectsError(error.to_string())
}

impl MemoryDropObjects for S3MemoryDropObjects {
    fn head<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, MemoryDropObjectsError>> {
        async move {
            let key = object_key(prefix, file);
            let meta = self.0.head(prefix, &key).await.map_err(objects_error)?;
            Ok(meta.map(|ObjectMeta { size, etag }| StoredObject { size, etag }))
        }
        .boxed()
    }

    fn read<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Vec<u8>, MemoryDropObjectsError>> {
        async move {
            let key = object_key(prefix, file);
            self.0.read_small(prefix, &key).await.map_err(objects_error)
        }
        .boxed()
    }

    fn copy<'a>(
        &'a self,
        source: &'a StorageUri,
        dest: &'a StorageUri,
        file: SnapshotFile,
        stored: &'a StoredObject,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>> {
        async move {
            let source_key = object_key(source, file);
            let dest_key = object_key(dest, file);
            let source_meta = ObjectMeta {
                size: stored.size,
                etag: stored.etag.clone(),
            };
            self.0
                .copy(source, &source_key, dest, &dest_key, &source_meta)
                .await
                .map_err(objects_error)
        }
        .boxed()
    }

    fn write<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>> {
        async move {
            let key = object_key(prefix, file);
            self.0
                .write(prefix, &key, body)
                .await
                .map_err(objects_error)
        }
        .boxed()
    }
}
