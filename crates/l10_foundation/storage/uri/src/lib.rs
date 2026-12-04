//! Parsing and canonical rendering of `s3://` object-store connection
//! strings: bucket, key prefix, region, optional endpoint and path-style
//! addressing in one self-describing value.

use std::str::FromStr;

/// Parsed shape of a self-describing object-store connection string.
///
/// Format: `s3://<bucket>/<key-prefix>?region=<region>[&endpoint=<url>][&path_style=true|false]`
///
/// `region` is required. `endpoint` defaults to none. `path_style`
/// defaults to `true` when an `endpoint` is present and `false`
/// otherwise; the query param overrides the default if supplied.
///
/// # Examples
///
/// ```rust
/// # use pplx_space_storage_uri::*;
/// let parts = StorageUri::parse(
///     "s3://my-bucket/objects/seed?region=us-east-1",
/// )?;
/// assert_eq!(parts.bucket, "my-bucket");
/// assert_eq!(parts.region, "us-east-1");
/// # Ok::<(), StorageUriParseError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageUri {
    pub bucket: String,
    /// Directory key under which the objects live. Empty when
    /// objects sit at the bucket root. Never has a trailing slash.
    pub key_prefix: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub path_style: bool,
}

/// A parsed storage URI coupled to the exact validated wire value it came
/// from.
///
/// Use this type when the precise object-store source is durable identity.
/// The parsed components are exposed only by shared reference so they cannot
/// diverge from the wire value.
#[derive(Debug, Clone)]
pub struct ExactStorageUri {
    parsed: StorageUri,
    wire: String,
}

impl PartialEq for ExactStorageUri {
    fn eq(&self, other: &Self) -> bool {
        self.parsed == other.parsed
    }
}

impl Eq for ExactStorageUri {}

/// Why a candidate storage URI didn't parse. Each variant carries the
/// offending input so callers can surface it in error messages.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum StorageUriParseError {
    #[error("not an s3:// URI: {0}")]
    NotS3(String),
    #[error("empty s3:// URI: {0}")]
    Empty(String),
    #[error("s3:// URI is missing bucket: {0}")]
    MissingBucket(String),
    #[error("s3:// URI missing required ?region=... query param: {0}")]
    MissingRegion(String),
    #[error("malformed query param '{pair}' in s3:// URI: {uri}")]
    MalformedQuery { pair: String, uri: String },
    #[error("path_style must be 'true' or 'false' in s3:// URI: {uri}")]
    InvalidPathStyle { uri: String },
    #[error("unsupported query param '{key}' in s3:// URI: {uri}")]
    UnsupportedQuery { key: String, uri: String },
}

impl StorageUri {
    /// Parses an `s3://` connection string. See the type-level docs for
    /// the format.
    pub fn parse(uri: &str) -> Result<Self, StorageUriParseError> {
        let rest = uri
            .strip_prefix("s3://")
            .ok_or_else(|| StorageUriParseError::NotS3(uri.to_string()))?;
        if rest.is_empty() {
            return Err(StorageUriParseError::Empty(uri.to_string()));
        }

        let (path, query) = match rest.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (rest, None),
        };

        let (bucket, key_prefix) = match path.split_once('/') {
            Some((b, p)) => (b.to_string(), p.trim_end_matches('/').to_string()),
            None => (path.to_string(), String::new()),
        };
        if bucket.is_empty() {
            // Catches both `s3:///path?...` (split_once arm with empty
            // bucket) and `s3://?region=...` (no slash at all, so the
            // None arm above tried to use the empty path as the
            // bucket).
            return Err(StorageUriParseError::MissingBucket(uri.to_string()));
        }

        let mut region: Option<String> = None;
        let mut endpoint: Option<String> = None;
        let mut path_style: Option<bool> = None;
        if let Some(q) = query {
            for pair in q.split('&').filter(|s| !s.is_empty()) {
                let (k, v) =
                    pair.split_once('=')
                        .ok_or_else(|| StorageUriParseError::MalformedQuery {
                            pair: pair.to_string(),
                            uri: uri.to_string(),
                        })?;
                match k {
                    "region" => region = Some(v.to_string()),
                    "endpoint" => endpoint = Some(v.to_string()),
                    "path_style" => {
                        path_style = Some(match v {
                            "true" => true,
                            "false" => false,
                            _ => {
                                return Err(StorageUriParseError::InvalidPathStyle {
                                    uri: uri.to_string(),
                                });
                            }
                        });
                    }
                    _ => {
                        return Err(StorageUriParseError::UnsupportedQuery {
                            key: k.to_string(),
                            uri: uri.to_string(),
                        });
                    }
                }
            }
        }

        let region = region.ok_or_else(|| StorageUriParseError::MissingRegion(uri.to_string()))?;
        let path_style = path_style.unwrap_or(endpoint.is_some());

        Ok(Self {
            bucket,
            key_prefix,
            region,
            endpoint,
            path_style,
        })
    }
}

impl FromStr for StorageUri {
    type Err = StorageUriParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Renders the canonical wire form, so anything that needs to *write* a
/// connection string derives it from the same type that validates reads.
///
/// Query params that carry no information are omitted: `endpoint` when there
/// is none, and `path_style` whenever it already equals the value
/// [`StorageUri::parse`] would infer from the presence of an endpoint. Both
/// omissions round-trip — `parse(&uri.to_string()) == uri` for every value
/// `parse` can produce — and the omission of `path_style` is what keeps real-S3
/// output down to `s3://<bucket>/<key-prefix>?region=<region>`.
impl std::fmt::Display for StorageUri {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "s3://{}", self.bucket)?;
        if !self.key_prefix.is_empty() {
            write!(f, "/{}", self.key_prefix)?;
        }
        write!(f, "?region={}", self.region)?;
        if let Some(endpoint) = &self.endpoint {
            write!(f, "&endpoint={endpoint}")?;
        }
        if self.path_style != self.endpoint.is_some() {
            write!(f, "&path_style={}", self.path_style)?;
        }
        Ok(())
    }
}

impl ExactStorageUri {
    /// Parse and retain an exact storage URI wire value.
    pub fn parse(uri: &str) -> Result<Self, StorageUriParseError> {
        Ok(Self {
            parsed: StorageUri::parse(uri)?,
            wire: uri.to_string(),
        })
    }

    pub fn parsed(&self) -> &StorageUri {
        &self.parsed
    }

    pub fn as_wire(&self) -> &str {
        &self.wire
    }
}

impl FromStr for ExactStorageUri {
    type Err = StorageUriParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

#[cfg(test)]
mod tests;
