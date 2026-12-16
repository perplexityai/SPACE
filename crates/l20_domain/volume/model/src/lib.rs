//! Volume identifiers and the vocabulary every volume track shares.
//!
//! A volume is a block device a tenant creates and then mounts (whole or by
//! relative [`VolumeSubpath`]) at one or more paths in a running sandbox. The
//! public API, the API-to-node call and the node's disk interface all name a
//! volume by [`VolumeId`], the access it is mounted with by [`VolumeAccess`],
//! and why an attach failed by [`VolumeFailureReason`]. Each wire format
//! converts to and from these.
//!
//! # Examples
//!
//! ```rust
//! # use pplx_space_volume_model::*;
//! let id = VolumeId::new();
//! assert_eq!(VolumeId::from_uuid(id.as_uuid()), id);
//! assert_eq!(VolumeAccess::Write.as_str(), "write");
//! assert_eq!(
//!     "path_not_empty".parse::<VolumeFailureReason>(),
//!     Ok(VolumeFailureReason::PathNotEmpty)
//! );
//! assert_eq!(
//!     "nested/dir".parse::<VolumeSubpath>().unwrap().as_str(),
//!     "nested/dir"
//! );
//! ```

#![forbid(unsafe_code)]

use std::fmt;
use std::str::FromStr;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Error returned when a volume UUID cannot be parsed.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
pub enum VolumeIdParseError {
    #[error("invalid volume UUID: {0}")]
    InvalidUuid(#[from] uuid::Error),
}

/// UUID identity of a volume. Displays and parses as the bare UUID; the
/// public API adds its `vol_` prefix.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "String", into = "String"))]
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VolumeId(Uuid);

impl VolumeId {
    /// Creates a new time-ordered volume UUID.
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub const fn from_uuid(value: Uuid) -> Self {
        Self(value)
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl Default for VolumeId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for VolumeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("VolumeId").field(&self.to_string()).finish()
    }
}

impl fmt::Display for VolumeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for VolumeId {
    type Err = VolumeIdParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(value).map(Self).map_err(Into::into)
    }
}

impl TryFrom<String> for VolumeId {
    type Error = VolumeIdParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::from_str(&value)
    }
}

impl From<VolumeId> for String {
    fn from(value: VolumeId) -> Self {
        value.to_string()
    }
}

/// Error returned when a string names no known value of a volume vocabulary.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
#[error("unsupported {kind} '{value}'")]
pub struct VolumeVocabularyParseError {
    kind: &'static str,
    value: String,
}

macro_rules! volume_vocabulary {
    ($(#[$meta:meta])* $name:ident, $label:literal, {$($(#[$vmeta:meta])* $variant:ident => $wire:literal),+ $(,)?}) => {
        $(#[$meta])*
        #[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
        pub enum $name {
            $(
                $(#[$vmeta])*
                #[cfg_attr(feature = "serde", serde(rename = $wire))]
                $variant
            ),+
        }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire),+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = VolumeVocabularyParseError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($wire => Ok(Self::$variant),)+
                    other => Err(VolumeVocabularyParseError {
                        kind: $label,
                        value: other.to_string(),
                    }),
                }
            }
        }
    };
}

volume_vocabulary!(
    /// How a sandbox may use a mounted volume. Only `write` exists in v1.
    VolumeAccess, "volume access", {
        /// Read and write.
        Write => "write",
    }
);

/// Error returned when a volume subpath is not a valid relative path without `..`.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
pub enum VolumeSubpathParseError {
    #[error("volume subpath must not be empty; omit subpath to mount the whole volume")]
    Empty,
    #[error("volume subpath must be relative, not absolute")]
    Absolute,
    #[error("volume subpath must not contain parent traversal ('..')")]
    ParentTraversal,
    #[error("volume subpath must not contain control characters")]
    ControlChar,
    #[error("volume subpath must name a subdirectory; omit subpath to mount the whole volume")]
    CurrentDirOnly,
}

/// Relative path within a volume without `..`. Absent on the wire means the
/// whole volume.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "String", into = "String"))]
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VolumeSubpath(String);

impl VolumeSubpath {
    pub fn parse(value: &str) -> Result<Self, VolumeSubpathParseError> {
        if value.is_empty() {
            return Err(VolumeSubpathParseError::Empty);
        }
        if value.chars().any(char::is_control) {
            return Err(VolumeSubpathParseError::ControlChar);
        }
        if value.starts_with('/') {
            return Err(VolumeSubpathParseError::Absolute);
        }
        if value.split('/').any(|part| part == "..") {
            return Err(VolumeSubpathParseError::ParentTraversal);
        }
        if !value.split('/').any(|part| !matches!(part, "" | ".")) {
            return Err(VolumeSubpathParseError::CurrentDirOnly);
        }
        Ok(Self(value.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for VolumeSubpath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("VolumeSubpath").field(&self.0).finish()
    }
}

impl fmt::Display for VolumeSubpath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for VolumeSubpath {
    type Err = VolumeSubpathParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for VolumeSubpath {
    type Error = VolumeSubpathParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<VolumeSubpath> for String {
    fn from(value: VolumeSubpath) -> Self {
        value.0
    }
}

volume_vocabulary!(
    /// Why attaching a volume to a sandbox failed. Stable strings: the failed
    /// operation keeps its reason; a volume left `failed_bound` mirrors it.
    VolumeFailureReason, "volume failure reason", {
        /// The node could not connect the disk to the sandbox.
        DeviceAttachFailed => "device_attach_failed",
        /// The disk was connected but the path inside the sandbox is not usable.
        MountFailed => "mount_failed",
        /// Contact was lost and the outcome could not be confirmed.
        AttachOutcomeUnknown => "attach_outcome_unknown",
        /// The target path inside the sandbox was non-empty before the device
        /// was connected; the operation failed without changing the volume.
        PathNotEmpty => "path_not_empty",
    }
);

#[cfg(test)]
mod tests;
