//! Where volumes are stored: the one reader of those settings, for every
//! service that acts on them.

use std::env::VarError;
use std::fmt;

use crate::Environment;

pub const BUCKET: &str = "SPACE_VOLUME_BUCKET";
pub const KEY_PREFIX: &str = "SPACE_VOLUME_KEY_PREFIX";
pub const REGION: &str = "SPACE_VOLUME_REGION";
pub const ROLE_ARN: &str = "SPACE_CREDMGR_VOLUME_ROLE_ARN";
const SNAPSHOT_BUCKET: &str = "SPACE_SNAPSHOT_BUCKET";

/// The volume settings of a process that has volumes on. Each value is trimmed,
/// and a blank one counts as unset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeSettings {
    pub bucket: Option<String>,
    pub key_prefix: Option<String>,
    pub region: Option<String>,
    pub role_arn: Option<String>,
}

/// Why a process must not start with the volume settings it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeSettingsError {
    NotUnicode(&'static str),
    NoSnapshotBucket,
    SharedBucket(String),
}

impl fmt::Display for VolumeSettingsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotUnicode(name) => write!(formatter, "{name} is not valid Unicode"),
            Self::NoSnapshotBucket => write!(
                formatter,
                "volumes are on, so {SNAPSHOT_BUCKET} must be set: without it \
                 {BUCKET} cannot be told apart from the snapshots bucket"
            ),
            Self::SharedBucket(bucket) => write!(
                formatter,
                "{BUCKET} and {SNAPSHOT_BUCKET} both name {bucket}: volumes need \
                 a bucket of their own"
            ),
        }
    }
}

impl std::error::Error for VolumeSettingsError {}

/// `None` when volumes are off, which is when none of the four settings is set.
///
/// # Errors
///
/// When volumes are on and the snapshots bucket is unset or is the volume
/// bucket, and when a setting cannot be read.
pub fn volume_settings(
    environment: &impl Environment,
) -> Result<Option<VolumeSettings>, VolumeSettingsError> {
    let read = |name: &'static str| match environment.var(name) {
        Ok(value) => Ok(Some(value.trim().to_owned()).filter(|value| !value.is_empty())),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => Err(VolumeSettingsError::NotUnicode(name)),
    };
    let settings = VolumeSettings {
        bucket: read(BUCKET)?,
        key_prefix: read(KEY_PREFIX)?,
        region: read(REGION)?,
        role_arn: read(ROLE_ARN)?,
    };
    if [
        &settings.bucket,
        &settings.key_prefix,
        &settings.region,
        &settings.role_arn,
    ]
    .iter()
    .all(|value| value.is_none())
    {
        return Ok(None);
    }
    let snapshots = read(SNAPSHOT_BUCKET)?.ok_or(VolumeSettingsError::NoSnapshotBucket)?;
    if settings.bucket.as_ref() == Some(&snapshots) {
        return Err(VolumeSettingsError::SharedBucket(snapshots));
    }
    Ok(Some(settings))
}
