//! Idempotency keys: a validated key string with an outer size cap, a
//! stricter parser for the HTTP `Idempotency-Key` header, and a generator
//! for requests that supplied none.

use std::fmt;
use std::str::FromStr;

use uuid::Uuid;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 64 * 1024;
/// Maximum byte length of an `Idempotency-Key` HTTP header, which every API
/// route that takes one checks with [`IdempotencyKey::parse_header`].
pub const MAX_IDEMPOTENCY_KEY_HEADER_BYTES: usize = 1024;

/// Error returned when an idempotency key fails validation.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
#[error("{0}")]
pub struct IdempotencyKeyParseError(&'static str);

/// Why an `Idempotency-Key` header value was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum IdempotencyKeyHeaderError {
    #[error("Idempotency-Key must not be empty")]
    Empty,
    #[error("Idempotency-Key exceeds {MAX_IDEMPOTENCY_KEY_HEADER_BYTES} bytes")]
    TooLong,
    #[error("Idempotency-Key must contain only printable ASCII characters, spaces and tabs")]
    InvalidEncoding,
}

/// Client-provided idempotency key for mutating APIs.
///
/// Use this to deduplicate retries without treating the key as a resource ID or
/// credential. Endpoint-specific code owns compatibility caps; use
/// [`IdempotencyKey::ensure_len_at_most`] at that boundary. The parser still
/// enforces a generous outer cap so accidental unbounded persistence or logging
/// cannot accept arbitrarily large request values.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_idempotency_key::*;
/// let key = IdempotencyKey::parse("create-process-123").unwrap();
/// assert_eq!(key.as_str(), "create-process-123");
/// ```
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "String", into = "String"))]
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// Parses a non-empty, NUL-free idempotency key within the outer safety cap.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use pplx_space_idempotency_key::*;
    /// assert!(IdempotencyKey::parse("request-1").is_ok());
    /// assert!(IdempotencyKey::parse("").is_err());
    /// ```
    pub fn parse(value: impl Into<String>) -> Result<Self, IdempotencyKeyParseError> {
        let value = value.into();
        non_empty_no_nul(&value)?;
        if value.len() > MAX_IDEMPOTENCY_KEY_BYTES {
            return Err(IdempotencyKeyParseError("idempotency key is too long"));
        }
        Ok(Self(value))
    }

    /// Parses an `Idempotency-Key` HTTP header value: 1 to
    /// [`MAX_IDEMPOTENCY_KEY_HEADER_BYTES`] bytes of printable ASCII, space or
    /// tab, which is what an HTTP header value can carry as text, without
    /// obs-text. API routes use this rule; [`IdempotencyKey::parse`] keeps its
    /// wider cap for keys that are already stored or travel between services.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use pplx_space_idempotency_key::*;
    /// assert!(IdempotencyKey::parse_header(b"request-1").is_ok());
    /// assert_eq!(
    ///     IdempotencyKey::parse_header("r\u{e9}quest".as_bytes()),
    ///     Err(IdempotencyKeyHeaderError::InvalidEncoding)
    /// );
    /// ```
    pub fn parse_header(value: &[u8]) -> Result<Self, IdempotencyKeyHeaderError> {
        if value.is_empty() {
            return Err(IdempotencyKeyHeaderError::Empty);
        }
        if value.len() > MAX_IDEMPOTENCY_KEY_HEADER_BYTES {
            return Err(IdempotencyKeyHeaderError::TooLong);
        }
        if !value
            .iter()
            .all(|byte| byte.is_ascii_graphic() || matches!(byte, b' ' | b'\t'))
        {
            return Err(IdempotencyKeyHeaderError::InvalidEncoding);
        }
        let value =
            std::str::from_utf8(value).map_err(|_| IdempotencyKeyHeaderError::InvalidEncoding)?;
        Ok(Self(value.to_owned()))
    }

    /// Returns this key only if it is within an endpoint-owned length cap.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use pplx_space_idempotency_key::*;
    /// let key = IdempotencyKey::parse("request-1").unwrap();
    /// assert!(key.clone().ensure_len_at_most(9).is_ok());
    /// assert!(key.ensure_len_at_most(8).is_err());
    /// ```
    pub fn ensure_len_at_most(self, max_len: usize) -> Result<Self, IdempotencyKeyParseError> {
        if self.0.len() > max_len {
            Err(IdempotencyKeyParseError("idempotency key is too long"))
        } else {
            Ok(self)
        }
    }

    /// Returns the validated idempotency key string.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use pplx_space_idempotency_key::*;
    /// let key = IdempotencyKey::parse("request-1").unwrap();
    /// assert_eq!(key.as_str(), "request-1");
    /// ```
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for IdempotencyKey {
    type Err = IdempotencyKeyParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for IdempotencyKey {
    type Error = IdempotencyKeyParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl From<IdempotencyKey> for String {
    fn from(value: IdempotencyKey) -> Self {
        value.0
    }
}

/// A fresh idempotency key for a request whose caller supplied none: a
/// UUIDv7.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_idempotency_key::*;
/// let key = generated_idempotency_key();
/// assert_ne!(key, generated_idempotency_key());
/// ```
pub fn generated_idempotency_key() -> IdempotencyKey {
    IdempotencyKey::parse(Uuid::now_v7().to_string())
        .expect("UUIDv7 string is a valid idempotency key")
}

fn non_empty_no_nul(value: &str) -> Result<(), IdempotencyKeyParseError> {
    if value.is_empty() {
        return Err(IdempotencyKeyParseError("value must not be empty"));
    }
    if value.contains('\0') {
        return Err(IdempotencyKeyParseError("value must not contain NUL"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
