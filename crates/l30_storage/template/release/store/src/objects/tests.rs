use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use pplx_space_object_store::{
    ObjectCredentials, ObjectMeta, ObjectStore, ObjectStoreError, ObjectTarget,
};

use super::{
    MAX_RELEASE_OBJECT_BYTES, ObjectAccessError, ReleaseObjects, TwinMetadataTarget,
    read_release_manifest, read_release_metadata,
};
use crate::test_support::MemoryReleaseObjects;

const TEMPLATE: &str = "seed";
const HASH: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const LOCATION: &str = "s3://templates-bucket/space/templates/seed/sha256:0123456789abcdef0123456789abcdef0123456789abcdef?region=us-east-1";

#[derive(Default)]
struct MapStore {
    objects: Mutex<HashMap<String, Vec<u8>>>,
}

#[async_trait]
impl ObjectStore for MapStore {
    async fn head(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
    ) -> Result<Option<ObjectMeta>, ObjectStoreError> {
        unreachable!()
    }

    async fn put_bytes(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
        _body: Bytes,
    ) -> Result<(), ObjectStoreError> {
        unreachable!()
    }

    async fn get_bytes(
        &self,
        _creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Vec<u8>, ObjectStoreError> {
        self.objects
            .lock()
            .expect("lock")
            .get(target.key)
            .cloned()
            .ok_or_else(|| ObjectStoreError::NotFound {
                key: target.key.to_owned(),
            })
    }

    async fn put_file(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
        _src: &Path,
    ) -> Result<u64, ObjectStoreError> {
        unreachable!()
    }

    async fn get_file(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
        _dst: &Path,
    ) -> Result<u64, ObjectStoreError> {
        unreachable!()
    }
}

fn credentials() -> ObjectCredentials {
    ObjectCredentials {
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        session_token: None,
    }
}

fn target() -> TwinMetadataTarget {
    TwinMetadataTarget::parse(LOCATION, TEMPLATE, HASH).expect("valid target")
}

#[tokio::test(flavor = "current_thread")]
async fn metadata_and_manifest_reads_enforce_release_object_cap() {
    let cap = usize::try_from(MAX_RELEASE_OBJECT_BYTES).expect("fits");
    let target = target();
    let creds = credentials();

    for (key, read_s3, read_mem_is_manifest) in [
        (target.shared_metadata_key(), false, false),
        (target.manifest_key(), true, true),
    ] {
        let store = MapStore::default();
        let mem = MemoryReleaseObjects::default();

        let at_cap = vec![b' '; cap];
        store
            .objects
            .lock()
            .expect("lock")
            .insert(key.clone(), at_cap.clone());
        mem.put(target.bucket(), &key, Bytes::from(at_cap));

        let got_s3 = if read_s3 {
            read_release_manifest(&store, &creds, &target).await
        } else {
            read_release_metadata(&store, &creds, &target).await
        }
        .expect("document at cap succeeds");
        assert_eq!(got_s3.len(), cap);

        let got_mem = if read_mem_is_manifest {
            mem.read_manifest(&target).await
        } else {
            mem.read_metadata(&target).await
        }
        .expect("in-memory fake accepts document at cap");
        assert_eq!(got_mem.len(), cap);

        let past_cap = vec![b' '; cap + 1];
        store
            .objects
            .lock()
            .expect("lock")
            .insert(key.clone(), past_cap.clone());
        mem.put(target.bucket(), &key, Bytes::from(past_cap));

        let err_s3 = if read_s3 {
            read_release_manifest(&store, &creds, &target).await
        } else {
            read_release_metadata(&store, &creds, &target).await
        }
        .map(|bytes| bytes.len())
        .expect_err("document past cap is refused");
        assert!(
            matches!(
                err_s3,
                ObjectAccessError::Store(ObjectStoreError::ObjectTooLarge {
                    key: ref err_key,
                    max_bytes,
                }) if err_key == &key && max_bytes == MAX_RELEASE_OBJECT_BYTES
            ),
            "unexpected S3 helper error: {err_s3:?}"
        );

        let err_mem = if read_mem_is_manifest {
            mem.read_manifest(&target).await
        } else {
            mem.read_metadata(&target).await
        }
        .map(|bytes| bytes.len())
        .expect_err("in-memory fake refuses document past cap");
        assert!(
            matches!(
                err_mem,
                ObjectAccessError::Store(ObjectStoreError::ObjectTooLarge {
                    key: ref err_key,
                    max_bytes,
                }) if err_key == &key && max_bytes == MAX_RELEASE_OBJECT_BYTES
            ),
            "unexpected MemoryReleaseObjects error: {err_mem:?}"
        );
    }
}
