//! What this crate repeats of a failed call to the store.
//!
//! An answer of the store to a failed request has a status, a short error
//! code, a request id and a message. The message, the rest of the body and
//! the headers are text that the store chose. A store can put parts of the
//! request there: the access key id of the signature, the session token,
//! the bytes it signed. This crate does not repeat that text in an error or
//! in a log line.
//!
//! Of an answer it says three things only: the HTTP status, the error code
//! and the request id. The code and the request id are text of the store
//! too. A code is shown only when it is on the fixed list of
//! `metrics.rs`; any other code reads `other`, with its length in bytes. A
//! secret can have the form of a code, so the form is not enough. A request
//! id has no such list: it is shown when it has the form and the length of
//! a request id. A value that is not shown is replaced as a whole. It is not
//! shortened, because the start of a secret is still a part of the secret.
//!
//! A call that failed with no answer has no status to show: the connection
//! failed, the request timed out, or the body of an answer was cut. For such
//! a call the crate says the cause, as the `Display` texts of the error and
//! of its sources. Most of these texts are fixed words of the HTTP client or
//! of the operating system. Some are not: a cause can name the endpoint
//! that the caller configured. So each text of the chain is shown only when
//! it is short and made of plain words, and is replaced by a fixed word
//! when it is not. A word of hex digits with a letter in it is not plain.
//!
//! The text of the SDK for a body that does not match its checksum prints
//! both checksums as hex, and the store chose one of them and the bytes of
//! the other. It reads as a fixed text with no value.
//!
//! [`StoreFailure`] is the one place that reads an SDK error into text.

use std::fmt;

use aws_sdk_s3::error::SdkError;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;

use crate::metrics::{OTHER_ERROR_CODE, error_code_tag};

/// Longest request id that is shown.
const REQUEST_ID_MAX_LEN: usize = 128;

/// Longest multipart upload id that is shown.
const UPLOAD_ID_MAX_LEN: usize = 256;

/// Longest entity tag that is shown.
const ETAG_MAX_LEN: usize = 128;

/// Most texts of one cause chain that are shown.
const CAUSE_MAX_LINKS: usize = 8;

/// Longest text of one error of a cause chain that is shown.
const CAUSE_LINK_MAX_LEN: usize = 120;

/// Longest word of a cause that is shown. The words of an error text are
/// short; a credential, a signature and a digest are long.
const WORD_MAX_LEN: usize = 32;

/// The characters of a cause that is shown, with ASCII letters and digits.
const CAUSE_MARKS: &[u8] = b" .,:;()[]'_-/";

/// Words of an error text that are also hex digits.
const HEX_LIKE_WORDS: [&str; 4] = ["add", "bad", "Bad", "be"];

/// In the text of the SDK for a body that does not match its checksum.
pub(crate) const CHECKSUM_MISMATCH: &str = "checksum mismatch";

/// Stands for that text, and ends the chain.
const DAMAGED_BODY: &str = "body checksum mismatch: the data read is damaged";

/// Stands for one text of a cause chain that is not shown.
const CAUSE_NOT_SHOWN: &str = "(not shown)";

/// Header in which S3 and the stores that speak its protocol name a request.
pub(crate) const REQUEST_ID_HEADER: &str = "x-amz-request-id";

/// Stands for a value of the store that has another form or length than the
/// one allowed for it.
const NOT_SHOWN: &str = "not-shown";

/// Stands for a value that the answer did not have.
const ABSENT: &str = "none";

/// Cause of a call that failed before the SDK had a request to send. The
/// text of the SDK for it can name what the caller configured, so it is not
/// repeated.
const NOT_BUILT: &str = "the request could not be built";

/// Cause of a call that failed with no answer in a way this crate does not
/// know.
pub(crate) const NO_ANSWER: &str = "the call failed with no answer";

/// What an error or a log line says about one failed call to the store.
///
/// For a call that the store answered: the HTTP status, the error code and
/// the request id of the answer, and nothing else of it. The code is shown
/// when it is on the fixed list of codes that this crate repeats; any other
/// code reads `other`, followed by its length, such as `other (20 bytes)`.
/// The request id is shown when it is 1 to 128 characters of ASCII letters,
/// digits, `.`, `_` and `-`, and reads `not-shown` when it has another form.
/// A value that the answer did not have reads `none`.
///
/// For a call that failed with no answer: its cause, as up to 8 short texts
/// of plain words. A text of the cause with another form, such as one that
/// holds a URL, reads `(not shown)`. A body that does not match its checksum
/// reads `body checksum mismatch: the data read is damaged`.
///
/// The `Display` text is the one this crate puts into
/// [`crate::ObjectStoreError`] and into its logs, such as
/// `status 403, code AccessDenied, request id 0A1B2C3D4E5F6071`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoreFailure {
    http_status: Option<u16>,
    error_code: Option<&'static str>,
    /// Length of a code that reads `other`.
    unlisted_code_len: Option<usize>,
    request_id: Option<String>,
    cause: Option<String>,
}

impl StoreFailure {
    /// Reads a failed call of the S3 SDK.
    ///
    /// The message of the store, the body of its answer and its headers
    /// other than `x-amz-request-id` are not read.
    pub fn of<E>(err: &SdkError<E, aws_smithy_runtime_api::http::Response>) -> Self
    where
        E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
    {
        if let Some(response) = err.raw_response() {
            return Self::answered(
                response.status().as_u16(),
                err.as_service_error().and_then(ProvideErrorMetadata::code),
                response.headers().get(REQUEST_ID_HEADER),
            );
        }
        Self::unanswered(match err {
            SdkError::DispatchFailure(_) | SdkError::TimeoutError(_) => cause_chain(err),
            SdkError::ConstructionFailure(_) => NOT_BUILT.to_string(),
            _ => NO_ANSWER.to_string(),
        })
    }

    /// A call that the store answered with `status`. `code` and
    /// `request_id` are the raw values of the answer.
    pub(crate) fn answered(status: u16, code: Option<&str>, request_id: Option<&str>) -> Self {
        Self {
            http_status: Some(status),
            error_code: code.map(shown_error_code),
            unlisted_code_len: code
                .filter(|code| shown_error_code(code) == OTHER_ERROR_CODE)
                .map(str::len),
            request_id: request_id.map(|id| shown_request_id(id).to_string()),
            cause: None,
        }
    }

    /// A call that failed with no answer, for `cause`.
    pub(crate) fn unanswered(cause: String) -> Self {
        Self {
            http_status: None,
            error_code: None,
            unlisted_code_len: None,
            request_id: None,
            cause: Some(cause),
        }
    }

    /// HTTP status of the answer; `None` when the call had no answer.
    pub fn http_status(&self) -> Option<u16> {
        self.http_status
    }

    /// Error code of the answer, or `other` for a code that is not on the
    /// fixed list; `None` when the answer had no code.
    pub fn error_code(&self) -> Option<&str> {
        self.error_code
    }

    /// Request id of the answer, or `not-shown` for an id with another
    /// form; `None` when the answer had no request id.
    pub fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }
}

impl fmt::Display for StoreFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(status) = self.http_status else {
            return f.write_str(self.cause.as_deref().unwrap_or(NO_ANSWER));
        };
        write!(
            f,
            "status {status}, code {}",
            self.error_code.unwrap_or(ABSENT)
        )?;
        if let Some(len) = self.unlisted_code_len {
            write!(f, " ({len} bytes)")?;
        }
        write!(
            f,
            ", request id {}",
            self.request_id.as_deref().unwrap_or(ABSENT)
        )
    }
}

/// `code` when it is on the list of codes that this crate repeats, and
/// `other` when it is not. For logs and error text only: what the crate
/// decides on a code reads the raw code.
pub(crate) fn shown_error_code(code: &str) -> &'static str {
    error_code_tag(code)
}

/// `id` when it has the form of a request id, and a fixed word when it does
/// not.
pub(crate) fn shown_request_id(id: &str) -> &str {
    if is_plain_name(id, REQUEST_ID_MAX_LEN, b"._-") {
        id
    } else {
        NOT_SHOWN
    }
}

/// `id` when it has the form of a multipart upload id, and a fixed word
/// when it does not. For logs only: requests carry the id as the store gave
/// it.
pub(crate) fn shown_upload_id(id: &str) -> &str {
    if is_plain_name(id, UPLOAD_ID_MAX_LEN, b"._-~") {
        id
    } else {
        NOT_SHOWN
    }
}

/// `etag` when it has the form of an entity tag, and a fixed word when it
/// does not. For logs only: requests carry the tag as the store gave it.
pub(crate) fn shown_etag(etag: &str) -> &str {
    if is_plain_name(etag, ETAG_MAX_LEN, b"\"._-") {
        etag
    } else {
        NOT_SHOWN
    }
}

/// Whether `text` is 1 to `max_len` characters, each an ASCII letter, a
/// digit or one of `marks`.
fn is_plain_name(text: &str, max_len: usize, marks: &[u8]) -> bool {
    !text.is_empty()
        && text.len() <= max_len
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || marks.contains(&byte))
}

/// The `Display` texts of `error` and of its sources, joined with `: `.
///
/// Only for an error that holds no answer of the store: a failed
/// connection, a timeout, a body that was cut. At most
/// [`CAUSE_MAX_LINKS`] texts are read. A text that is not plain (see
/// [`is_plain_cause`]) reads `(not shown)`; the texts after it are still
/// read, so the cause at the end of the chain stays. A checksum mismatch
/// reads [`DAMAGED_BODY`], and nothing under it is read.
pub(crate) fn cause_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = String::new();
    let mut next = Some(error);
    let mut links = 0;
    while let Some(error) = next {
        if links == CAUSE_MAX_LINKS {
            break;
        }
        if links > 0 {
            text.push_str(": ");
        }
        let link = error.to_string();
        if link.contains(CHECKSUM_MISMATCH) {
            text.push_str(DAMAGED_BODY);
            break;
        }
        if is_plain_cause(&link) {
            text.push_str(&link);
        } else {
            text.push_str(CAUSE_NOT_SHOWN);
        }
        next = error.source();
        links += 1;
    }
    text
}

/// Whether `link` is a short text of plain words: at most
/// [`CAUSE_LINK_MAX_LEN`] characters, each an ASCII letter, a digit or one
/// of [`CAUSE_MARKS`], no `//`, no word longer than [`WORD_MAX_LEN`] and no
/// word of hex digits (see [`is_hex_word`]). A URL, a header, a query, a
/// text with a line break, a long word and hex digits are not plain.
fn is_plain_cause(link: &str) -> bool {
    !link.is_empty()
        && link.len() <= CAUSE_LINK_MAX_LEN
        && link
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || CAUSE_MARKS.contains(&byte))
        && !link.contains("//")
        && link.split(' ').all(|word| word.len() <= WORD_MAX_LEN)
        && !link
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(is_hex_word)
}

/// Whether `word` is two or more hex digits, with or without `0x`, at least
/// one of them a letter, and not one of [`HEX_LIKE_WORDS`]. A word of
/// decimal digits only is kept: the number of an OS error is one.
fn is_hex_word(word: &str) -> bool {
    let digits = word
        .strip_prefix("0x")
        .or_else(|| word.strip_prefix("0X"))
        .unwrap_or(word);
    digits.len() >= 2
        && digits.bytes().all(|byte| byte.is_ascii_hexdigit())
        && digits.bytes().any(|byte| byte.is_ascii_alphabetic())
        && !HEX_LIKE_WORDS.contains(&word)
}

#[cfg(test)]
mod tests;
