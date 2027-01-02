//! Bounded reads of objects in a session-authorized volume.
use pplx_space_object_store::{ObjectStore, ObjectTarget, S3ObjectStore};

/// Temporary credentials supplied by the host, never the default chain.
pub struct ObjectCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
}

#[derive(Debug, thiserror::Error)]
#[error("volume object read failed")]
pub struct ReadError;

#[derive(Default)]
pub struct VolumeReader(S3ObjectStore);

impl VolumeReader {
    pub async fn read(
        &self,
        credentials: ObjectCredentials,
        bucket: &str,
        region: &str,
        key: &str,
        endpoint: Option<&str>,
    ) -> Result<Vec<u8>, ReadError> {
        let creds = pplx_space_object_store::ObjectCredentials {
            access_key_id: credentials.access_key_id,
            secret_access_key: credentials.secret_access_key,
            session_token: Some(credentials.session_token),
        };
        let target = ObjectTarget {
            bucket,
            region,
            key,
            endpoint,
            path_style: endpoint.is_some(),
        };
        self.0
            .get_bytes_bounded(&creds, target, 1024 * 1024)
            .await
            .map_err(|_| ReadError)
    }
}
