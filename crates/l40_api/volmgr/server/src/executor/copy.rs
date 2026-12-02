//! Durable byte-preserving copies. Source retention and publication belong to
//! the caller; this job never rewrites metadata or falls back to a download.

use super::*;
use pplx_space_artifact_model::{ExactStorageUri, StorageUriParseError};
use pplx_space_object_store::CopyStorageClass;
use pplx_space_subject_model::SubjectIdParseError;
use pplx_space_volmgr_client::proto::{
    CopyObjectRequest, CopyStorageClass as WireCopyStorageClass,
};

pub(crate) const KIND: &str = "copy_object";
// A worker that predates explicit classes must reject these recovered jobs
// rather than deserializing them as ordinary copies.
pub(crate) const CLASSED_KIND: &str = "copy_object_with_storage_class";

#[derive(Debug, thiserror::Error)]
pub(crate) enum CopyInputError {
    #[error("invalid copy subject: {0}")]
    Subject(#[from] SubjectIdParseError),
    #[error("invalid copy storage URI: {0}")]
    Uri(#[from] StorageUriParseError),
    #[error("object copies require a sandbox subject")]
    NotSandbox,
    #[error("copy source and destination must use the same object store")]
    DifferentStore,
    #[error("copy requires two different, nonempty object keys")]
    InvalidObjects,
    #[error("invalid destination storage class: {0}")]
    InvalidStorageClass(i32),
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "CopyObjectRequest", into = "CopyObjectRequest")]
pub(crate) struct CopyPayload {
    subject: SubjectId,
    source: ExactStorageUri,
    destination: ExactStorageUri,
    storage_class: Option<CopyStorageClass>,
    not_after_unix_ms: Option<i64>,
}

impl TryFrom<CopyObjectRequest> for CopyPayload {
    type Error = CopyInputError;

    fn try_from(request: CopyObjectRequest) -> Result<Self, Self::Error> {
        let subject = request.subject_id.parse()?;
        if !matches!(subject, SubjectId::Sandbox(_)) {
            return Err(CopyInputError::NotSandbox);
        }
        let source = ExactStorageUri::parse(&request.source_s3_uri)?;
        let destination = ExactStorageUri::parse(&request.destination_s3_uri)?;
        let a = source.parsed();
        let b = destination.parsed();
        if a.bucket != b.bucket
            || a.region != b.region
            || a.endpoint != b.endpoint
            || a.path_style != b.path_style
        {
            return Err(CopyInputError::DifferentStore);
        }
        if a.key_prefix.is_empty() || b.key_prefix.is_empty() || a.key_prefix == b.key_prefix {
            return Err(CopyInputError::InvalidObjects);
        }
        let storage_class = request
            .destination_storage_class
            .map(|value| match WireCopyStorageClass::try_from(value) {
                Ok(WireCopyStorageClass::Hot) => Ok(CopyStorageClass::Hot),
                Ok(WireCopyStorageClass::Cold) => Ok(CopyStorageClass::Cold),
                Ok(WireCopyStorageClass::Unspecified) | Err(_) => {
                    Err(CopyInputError::InvalidStorageClass(value))
                }
            })
            .transpose()?;
        Ok(Self {
            subject,
            source,
            destination,
            storage_class,
            not_after_unix_ms: request.not_after_unix_ms,
        })
    }
}

impl From<CopyPayload> for CopyObjectRequest {
    fn from(payload: CopyPayload) -> Self {
        Self {
            subject_id: payload.subject.to_string(),
            source_s3_uri: payload.source.as_wire().to_string(),
            destination_s3_uri: payload.destination.as_wire().to_string(),
            destination_storage_class: payload.storage_class.map(|class| match class {
                CopyStorageClass::Hot => WireCopyStorageClass::Hot as i32,
                CopyStorageClass::Cold => WireCopyStorageClass::Cold as i32,
            }),
            not_after_unix_ms: payload.not_after_unix_ms,
        }
    }
}

impl CopyPayload {
    pub(crate) fn subject(&self) -> &SubjectId {
        &self.subject
    }
    pub(crate) fn destination(&self) -> &ExactStorageUri {
        &self.destination
    }

    /// Time left before the caller's deadline, zero once it has passed, or
    /// `None` when the copy has no deadline. The deadline is a database-clock
    /// value read against this worker's clock, so bounded skew is assumed.
    fn remaining(&self) -> Option<std::time::Duration> {
        self.not_after_unix_ms.map(|not_after| {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(i64::MAX, |elapsed| {
                    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
                });
            std::time::Duration::from_millis(
                u64::try_from(not_after.saturating_sub(now)).unwrap_or(0),
            )
        })
    }

    /// Whether the caller's deadline for this copy has passed.
    pub(crate) fn expired(&self) -> bool {
        self.remaining().is_some_and(|left| left.is_zero())
    }

    pub(crate) fn kind(&self) -> &'static str {
        match self.storage_class {
            None => KIND,
            Some(_) => CLASSED_KIND,
        }
    }

    pub(crate) fn dedup_key(&self) -> String {
        let mut hash = Sha256::new();
        for value in [
            self.subject.to_string(),
            self.source.parsed().to_string(),
            self.destination.parsed().to_string(),
        ] {
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value.as_bytes());
        }
        if let Some(class) = self.storage_class {
            let value = class.as_str();
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value.as_bytes());
        }
        if let Some(not_after) = self.not_after_unix_ms {
            hash.update(b"not_after");
            hash.update(not_after.to_be_bytes());
        }
        format!("{}:{}", self.kind(), hex_encode(&hash.finalize()))
    }
}

impl TransferExecutor {
    pub(super) async fn execute_copy_object(
        &self,
        job: &Job,
        cancellation: CancellationToken,
    ) -> Result<i64, JobError> {
        let payload: CopyPayload = job.payload_as().map_err(|error| {
            JobError::permanent_with_reason(JobFailureReason::InvalidInput, error)
        })?;
        if job.kind != payload.kind() {
            return Err(JobError::permanent_with_reason(
                JobFailureReason::InvalidInput,
                "copy job kind does not match destination storage class",
            ));
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(JobError::retriable("object copy cancelled")),
            result = self.copy_object_inner(&payload) => result,
        }
    }

    async fn copy_object_inner(&self, payload: &CopyPayload) -> Result<i64, JobError> {
        let Some(budget) = payload.remaining() else {
            return self.copy_object_attempt(payload).await;
        };
        // Every attempt, including a recovered one, refuses before it asks for
        // credentials. The budget is read once per attempt and then runs on the
        // monotonic clock; dropping a timed-out attempt makes a best-effort abort of
        // any multipart upload.
        if budget.is_zero() {
            return Err(copy_deadline_passed());
        }
        tokio::time::timeout(budget, self.copy_object_attempt(payload))
            .await
            .unwrap_or_else(|_| Err(copy_deadline_passed()))
    }

    async fn copy_object_attempt(&self, payload: &CopyPayload) -> Result<i64, JobError> {
        let source = payload.source.parsed();
        let destination = payload.destination.parsed();
        let creds = match &self.config.static_credentials {
            Some(creds) => creds.clone(),
            None => {
                crate::credentials::exchange_copy_credentials(source, destination, &payload.subject)
                    .await
                    .map_err(|error| {
                        classify_storage_credentials("copy credential exchange", error)
                    })?
            }
        };
        let source_target = target(source);
        let destination_target = target(destination);
        let source_meta = self
            .store
            .head(&creds, source_target)
            .await
            .map_err(|error| classify(&error))?
            .ok_or_else(|| {
                JobError::permanent_with_reason(
                    JobFailureReason::NotFound,
                    "copy source object is missing",
                )
            })?;
        let destination_meta = if let Some(class) = payload.storage_class {
            self.store
                .copy_object_with_storage_class(
                    &creds,
                    source_target,
                    destination_target,
                    &source_meta,
                    class,
                )
                .await
                .map_err(|error| match error {
                    ObjectStoreError::CopyStorageClassUnsupported => {
                        JobError::permanent_with_reason(JobFailureReason::InvalidInput, error)
                    }
                    // The backend accepted a valid request but stored another class.
                    ObjectStoreError::CopyStorageClassMismatch { .. } => {
                        JobError::permanent_with_reason(JobFailureReason::Internal, error)
                    }
                    _ => classify(&error),
                })?
        } else {
            self.store
                .copy_object(&creds, source_target, destination_target, &source_meta)
                .await
                .map_err(|error| classify(&error))?;
            self.store
                .head(&creds, destination_target)
                .await
                .map_err(|error| classify(&error))?
                .ok_or_else(|| JobError::retriable("copied object is not visible"))?
        };
        if destination_meta.size != source_meta.size {
            return Err(JobError::retriable(format!(
                "copied object length {} differs from source length {}",
                destination_meta.size, source_meta.size
            )));
        }
        bytes_len_to_job_i64(source_meta.size, "copied object size")
    }
}

fn copy_deadline_passed() -> JobError {
    JobError::permanent_with_reason(
        JobFailureReason::InvalidInput,
        "object copy deadline has passed",
    )
}

fn target(uri: &StorageUri) -> ObjectTarget<'_> {
    ObjectTarget {
        bucket: &uri.bucket,
        key: &uri.key_prefix,
        region: &uri.region,
        endpoint: uri.endpoint.as_deref(),
        path_style: uri.path_style,
    }
}

#[cfg(test)]
mod tests;
