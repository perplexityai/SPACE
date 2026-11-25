use std::path::Path;

use async_trait::async_trait;
use bytes::Bytes;
use pplx_space_artifact_model::StorageUri;
use pplx_space_object_store::{
    ObjectCredentials, ObjectMeta, ObjectStore, ObjectStoreError, ObjectTarget,
};

use super::{MAX_SMALL_OBJECT_BYTES, decode, read_small_from};

struct SwappedAfterHeadStore {
    head_size: u64,
    get_body: Vec<u8>,
}

#[async_trait]
impl ObjectStore for SwappedAfterHeadStore {
    async fn head(
        &self,
        _creds: &ObjectCredentials,
        _target: ObjectTarget<'_>,
    ) -> Result<Option<ObjectMeta>, ObjectStoreError> {
        Ok(Some(ObjectMeta {
            size: self.head_size,
            etag: None,
        }))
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
        _target: ObjectTarget<'_>,
    ) -> Result<Vec<u8>, ObjectStoreError> {
        Ok(self.get_body.clone())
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

fn prefix() -> StorageUri {
    StorageUri::parse("s3://snapshots-bucket/prefix?region=us-east-1").expect("valid URI")
}

/// Appends a zstd skippable frame (`0x184D2A50` + little-endian payload length)
/// so the stored object reaches `stored_len` while still decoding to `payload`.
fn zstd_padded_to(payload: &[u8], stored_len: usize) -> Vec<u8> {
    let mut out = zstd::encode_all(payload, 3).expect("compresses");
    let pad_payload_len = stored_len
        .checked_sub(out.len() + 8)
        .expect("target stored_len fits skippable frame header");
    out.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18]);
    out.extend_from_slice(
        &u32::try_from(pad_payload_len)
            .expect("pad fits u32")
            .to_le_bytes(),
    );
    out.resize(stored_len, 0);
    out
}

#[test]
fn an_uncompressed_object_reads_as_is() {
    let body = br#"{"version":2}"#.to_vec();
    assert_eq!(decode(body.clone()).expect("decodes"), body);
}

#[test]
fn an_uncompressed_object_past_the_cap_is_refused() {
    let len = usize::try_from(MAX_SMALL_OBJECT_BYTES).expect("fits") + 1;
    decode(vec![b' '; len]).expect_err("over the cap");
}

#[test]
fn a_zstd_object_reads_decoded() {
    let body = br#"{"version":2}"#.to_vec();
    let compressed = zstd::encode_all(body.as_slice(), 3).expect("compresses");
    assert_eq!(decode(compressed).expect("decodes"), body);
}

#[test]
fn a_zstd_object_past_the_cap_is_refused() {
    let len = usize::try_from(MAX_SMALL_OBJECT_BYTES).expect("fits") + 1;
    let compressed = zstd::encode_all(vec![b' '; len].as_slice(), 3).expect("compresses");
    decode(compressed).expect_err("over the cap");
}

#[test]
fn a_corrupt_zstd_object_is_refused() {
    decode(vec![0x28, 0xb5, 0x2f, 0xfd, 0, 1, 2]).expect_err("corrupt");
}

#[tokio::test]
async fn read_small_bounds_stored_bytes_when_replaced_after_head() {
    let cap = usize::try_from(MAX_SMALL_OBJECT_BYTES).expect("fits");
    let payload = br#"{"version":2}"#;

    let at_cap = SwappedAfterHeadStore {
        head_size: 16,
        get_body: zstd_padded_to(payload, cap),
    };
    let got = read_small_from(&at_cap, &credentials(), &prefix(), "metadata.json")
        .await
        .expect("stored body at MAX_SMALL_OBJECT_BYTES succeeds");
    assert_eq!(got, payload);

    // Even when a swapped zstd object decodes to a tiny payload, a stored body
    // past `MAX_SMALL_OBJECT_BYTES` is refused by `get_bytes_bounded`.
    let past_cap = SwappedAfterHeadStore {
        head_size: 16,
        get_body: zstd_padded_to(payload, cap + 1),
    };
    let err = read_small_from(&past_cap, &credentials(), &prefix(), "metadata.json")
        .await
        .map(|bytes| bytes.len())
        .expect_err("stored body past MAX_SMALL_OBJECT_BYTES is refused");
    assert_eq!(
        err.to_string(),
        format!("object exceeds {MAX_SMALL_OBJECT_BYTES} bytes")
    );
}
