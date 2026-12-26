//! What a clean-up job needs to remove the file at one exact key: see what is
//! there, abort its open multipart uploads, and delete the object.
//!
//! Every call names one key. Nothing here removes by prefix.
//!
//! An error of these calls, and the line they log for it, repeat none of the
//! store's reply but the HTTP status and a request id of the usual form.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::head_object::{HeadObjectError, HeadObjectOutput};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::FinalizerInterceptorContextRef;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::DateTime;
use aws_smithy_types::config_bag::ConfigBag;
use aws_smithy_types::date_time::Format;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use pplx_space_s3_http_client::{DEFAULT_POOL_IDLE_TIMEOUT, s3_http_client_without_proxy};
use tracing::warn;

use crate::{ObjectCredentials, ObjectTarget, S3ObjectStore, S3Operation, classify_s3_sdk_error};

#[derive(Debug, thiserror::Error)]
#[error("S3 {operation} failed: {message}")]
pub struct CleanupError {
    operation: &'static str,
    message: String,
}

impl CleanupError {
    pub fn new(operation: &'static str, message: impl Into<String>) -> Self {
        Self {
            operation,
            message: message.into(),
        }
    }
}

/// What the store holds at one key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Leftovers {
    pub object: Option<LeftoverObject>,
    pub uploads: Vec<OpenUpload>,
    /// The store's own clock, from the `Date` header of its answer. `None`
    /// when it sent none.
    pub store_time: Option<SystemTime>,
}

impl Leftovers {
    pub fn is_empty(&self) -> bool {
        self.object.is_none() && self.uploads.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeftoverObject {
    /// `None` when the store did not say.
    pub last_modified: Option<SystemTime>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenUpload {
    pub upload_id: String,
    /// `None` when the store did not say.
    pub initiated: Option<SystemTime>,
}

#[async_trait]
pub trait ObjectCleanup: Send + Sync {
    /// The object and the open multipart uploads at exactly `target.key`.
    async fn leftovers(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Leftovers, CleanupError>;

    /// The size of the object at `target.key`, or `None` when there is none.
    /// An object whose size the store does not give is an error.
    async fn object_size(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Option<u64>, CleanupError>;

    /// Aborts one open upload of `target.key`. An upload that is already gone
    /// is not an error.
    async fn abort_upload(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
        upload_id: &str,
    ) -> Result<(), CleanupError>;

    /// Deletes the object at `target.key`. A missing object is not an error.
    async fn delete_object(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<(), CleanupError>;
}

/// Keeps the `Date` header of the last answer to one request.
#[derive(Debug)]
struct AnswerDate(Arc<Mutex<Option<SystemTime>>>);

impl Intercept for AnswerDate {
    fn name(&self) -> &'static str {
        "pplx-space-object-store-answer-date"
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let date = context
            .response()
            .and_then(|response| response.headers().get("date"))
            .and_then(|date| DateTime::from_str(date, Format::HttpDate).ok())
            .and_then(|date| system_time(&date));
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = date;
        Ok(())
    }
}

fn system_time(time: &DateTime) -> Option<SystemTime> {
    let secs = u64::try_from(time.secs()).ok()?;
    UNIX_EPOCH.checked_add(Duration::new(secs, time.subsec_nanos()))
}

/// What an error says of a failed call. The error code and the message of an
/// answer are text the store chose, and can quote the request, so neither is
/// repeated.
fn failure_text<E>(err: &crate::S3SdkError<E>) -> String
where
    E: ProvideErrorMetadata,
{
    let Some(response) = err.raw_response() else {
        let kind = classify_s3_sdk_error(err).kind;
        return format!("the call failed with no answer ({kind})");
    };
    let request_id = match response.headers().get("x-amz-request-id") {
        None => "none",
        Some(id)
            if (1..=128).contains(&id.len())
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte)) =>
        {
            id
        }
        Some(_) => "not-shown",
    };
    format!(
        "status {}, request id {request_id}",
        response.status().as_u16()
    )
}

/// Counts and logs a failed call, without the text of the store's reply.
fn failed<E>(
    operation: S3Operation,
    target: &ObjectTarget<'_>,
    err: &crate::S3SdkError<E>,
) -> CleanupError
where
    E: ProvideErrorMetadata,
{
    let classification = classify_s3_sdk_error(err);
    let http_status = classification.http_status_tag();
    crate::metrics::s3_error(
        operation.as_str(),
        classification.kind.as_str(),
        "other",
        &http_status,
    );
    let message = failure_text(err);
    warn!(
        operation = operation.as_str(),
        bucket = target.bucket,
        key = target.key,
        error_kind = classification.kind.as_str(),
        http_status,
        error = %message,
        "S3 object-store operation failed"
    );
    CleanupError::new(operation.as_str(), message)
}

impl S3ObjectStore {
    /// A store whose requests go to the endpoint itself, whatever proxy the
    /// environment names.
    pub fn without_proxy() -> Self {
        let mut store = Self::new();
        let config = store
            .base
            .config()
            .to_builder()
            .http_client(s3_http_client_without_proxy(DEFAULT_POOL_IDLE_TIMEOUT))
            .build();
        store.base = Client::from_conf(config);
        store
    }

    /// The object's headers, or `None` when there is no object.
    async fn head_for_cleanup(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Option<HeadObjectOutput>, CleanupError> {
        const OPERATION: S3Operation = S3Operation::HeadObject;
        match self
            .base
            .head_object()
            .bucket(target.bucket)
            .key(target.key)
            .customize()
            .config_override(self.op_config(creds, &target, OPERATION))
            .send()
            .await
        {
            Ok(head) => Ok(Some(head)),
            Err(SdkError::ServiceError(svc))
                if matches!(svc.err(), HeadObjectError::NotFound(_)) =>
            {
                Ok(None)
            }
            Err(err) => Err(failed(OPERATION, &target, &err)),
        }
    }

    async fn open_uploads(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
        date: &Arc<Mutex<Option<SystemTime>>>,
    ) -> Result<Vec<OpenUpload>, CleanupError> {
        const OPERATION: S3Operation = S3Operation::ListMultipartUploads;
        let mut found = Vec::new();
        let mut key_marker: Option<String> = None;
        let mut upload_id_marker: Option<String> = None;
        loop {
            // S3 filters by prefix only, so other keys that start with this
            // one come back too and are dropped here.
            let page = self
                .base
                .list_multipart_uploads()
                .bucket(target.bucket)
                .prefix(target.key)
                .set_key_marker(key_marker.clone())
                .set_upload_id_marker(upload_id_marker.clone())
                .customize()
                .interceptor(AnswerDate(date.clone()))
                .config_override(self.op_config(creds, &target, OPERATION))
                .send()
                .await
                .map_err(|err| failed(OPERATION, &target, &err))?;
            for upload in page.uploads() {
                if upload.key() != Some(target.key) {
                    continue;
                }
                // It cannot be aborted, and the key is not clear while it is open.
                let Some(upload_id) = upload.upload_id() else {
                    return Err(CleanupError::new(
                        OPERATION.as_str(),
                        "an open upload of this key has no id",
                    ));
                };
                found.push(OpenUpload {
                    upload_id: upload_id.to_string(),
                    initiated: upload.initiated().and_then(system_time),
                });
            }
            if page.is_truncated() != Some(true) {
                return Ok(found);
            }
            let next = (
                page.next_key_marker().map(str::to_string),
                page.next_upload_id_marker().map(str::to_string),
            );
            if next.0.is_none() || next == (key_marker, upload_id_marker) {
                return Err(CleanupError::new(
                    OPERATION.as_str(),
                    "a truncated page gave no new marker",
                ));
            }
            (key_marker, upload_id_marker) = next;
        }
    }
}

#[async_trait]
impl ObjectCleanup for S3ObjectStore {
    async fn leftovers(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Leftovers, CleanupError> {
        let date = Arc::default();
        let uploads = self.open_uploads(creds, target, &date).await?;
        let object = self
            .head_for_cleanup(creds, target)
            .await?
            .map(|head| LeftoverObject {
                last_modified: head.last_modified().and_then(system_time),
            });
        let store_time = *date.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(Leftovers {
            object,
            uploads,
            store_time,
        })
    }

    async fn object_size(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<Option<u64>, CleanupError> {
        const OPERATION: S3Operation = S3Operation::HeadObject;
        let head = self.head_for_cleanup(creds, target).await?;
        head.map(|head| {
            head.content_length()
                .and_then(|size| u64::try_from(size).ok())
                .ok_or_else(|| CleanupError::new(OPERATION.as_str(), "the answer gave no size"))
        })
        .transpose()
    }

    async fn abort_upload(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
        upload_id: &str,
    ) -> Result<(), CleanupError> {
        const OPERATION: S3Operation = S3Operation::AbortMultipartUpload;
        match self
            .base
            .abort_multipart_upload()
            .bucket(target.bucket)
            .key(target.key)
            .upload_id(upload_id)
            .customize()
            .config_override(self.op_config(creds, &target, OPERATION))
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(SdkError::ServiceError(svc)) if svc.err().is_no_such_upload() => Ok(()),
            Err(err) => Err(failed(OPERATION, &target, &err)),
        }
    }

    async fn delete_object(
        &self,
        creds: &ObjectCredentials,
        target: ObjectTarget<'_>,
    ) -> Result<(), CleanupError> {
        const OPERATION: S3Operation = S3Operation::DeleteObject;
        self.base
            .delete_object()
            .bucket(target.bucket)
            .key(target.key)
            .customize()
            .config_override(self.op_config(creds, &target, OPERATION))
            .send()
            .await
            .map(|_| ())
            .map_err(|err| failed(OPERATION, &target, &err))
    }
}

#[cfg(test)]
mod error_text_tests;
#[cfg(test)]
mod tests;
