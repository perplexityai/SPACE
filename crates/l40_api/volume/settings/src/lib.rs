//! Where volumes are stored: the one reader of those settings, for every
//! service that acts on them.

mod metrics;

use std::env::VarError;

use pplx_space_env_vars::Environment;

pub const BUCKET: &str = "SPACE_VOLUME_BUCKET";
pub const KEY_PREFIX: &str = "SPACE_VOLUME_KEY_PREFIX";
pub const REGION: &str = "SPACE_VOLUME_REGION";
pub const ROLE_ARN: &str = "SPACE_CREDMGR_VOLUME_ROLE_ARN";
pub const BYOK_VOLUME_ENCRYPTION: &str = "SPACE_BYOK_VOLUME_ENCRYPTION";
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

/// Whether this deployment requires customer-key encryption of disks. Volumes
/// cannot use a customer key yet, so every volume request is then refused.
pub fn byok_volume_encryption(environment: &impl Environment) -> bool {
    pplx_space_env_vars::env_flag(
        environment.var(BYOK_VOLUME_ENCRYPTION).ok().as_deref(),
        false,
    )
}

/// What [`byok_volume_encryption`] does to a process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByokRefusal {
    /// Volumes are off: nothing the process serves today is refused.
    VolumesOff,
    /// Volumes are configured, but none can be created or attached.
    VolumesOn,
    /// The process does not read the volume settings.
    VolumesUnknown,
}

/// Settings that cannot be read count as volumes on: the louder answer.
pub fn byok_refusal(environment: &impl Environment) -> Option<ByokRefusal> {
    byok_volume_encryption(environment).then(|| match volume_settings(environment) {
        Ok(None) => ByokRefusal::VolumesOff,
        Ok(Some(_)) | Err(_) => ByokRefusal::VolumesOn,
    })
}

/// Logs and counts [`byok_refusal`], once at startup, for the process that
/// reads the volume settings. It never stops a process: traffic that uses no
/// volume is served as before.
pub fn report_byok_refusal(environment: &impl Environment) {
    report(byok_refusal(environment));
}

/// [`report_byok_refusal`] for a process that does not read the volume
/// settings, and so cannot say whether volumes are on.
pub fn report_byok_refusal_volumes_unknown(environment: &impl Environment) {
    report(byok_volume_encryption(environment).then_some(ByokRefusal::VolumesUnknown));
}

fn report(refusal: Option<ByokRefusal>) {
    let Some(refusal) = refusal else {
        return;
    };
    let volumes = match refusal {
        ByokRefusal::VolumesOff => {
            tracing::warn!(
                "{BYOK_VOLUME_ENCRYPTION} is on: volume requests would be refused, \
                 since volumes cannot use a customer key"
            );
            "off"
        }
        ByokRefusal::VolumesOn => {
            tracing::error!(
                "volumes are on with {BYOK_VOLUME_ENCRYPTION}: every volume create and \
                 attach is refused, since volumes cannot use a customer key"
            );
            "on"
        }
        ByokRefusal::VolumesUnknown => {
            tracing::warn!(
                "{BYOK_VOLUME_ENCRYPTION} is on: volume requests are refused, since volumes \
                 cannot use a customer key; whether volumes are on is unknown here"
            );
            "unknown"
        }
    };
    metrics::byok_refusal_configured(volumes);
}

/// Why a process must not start with the volume settings it was given.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VolumeSettingsError {
    #[error("{0} is not valid Unicode")]
    NotUnicode(&'static str),
    #[error(
        "volumes are on, so {SNAPSHOT_BUCKET} must be set: without it \
         {BUCKET} cannot be told apart from the snapshots bucket"
    )]
    NoSnapshotBucket,
    #[error(
        "{BUCKET} and {SNAPSHOT_BUCKET} both name {0}: volumes need \
         a bucket of their own"
    )]
    SharedBucket(String),
    /// Volumes are on and this setting, which the service cannot do
    /// without, is unset or blank.
    #[error("volumes are on, so {0} must be set")]
    Missing(&'static str),
}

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

/// The settings the volume manager needs, none of them missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeManagerSettings {
    pub bucket: String,
    pub key_prefix: String,
    pub region: String,
}

/// The settings the credential authority needs, none of them missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeAuthoritySettings {
    pub bucket: String,
    pub key_prefix: String,
    pub role_arn: String,
}

/// [`volume_settings`] for the volume manager. No value stands in for a
/// missing one.
///
/// # Errors
///
/// As [`volume_settings`], and when volumes are on without a bucket, a key
/// prefix or a region.
pub fn volume_manager_settings(
    environment: &impl Environment,
) -> Result<Option<VolumeManagerSettings>, VolumeSettingsError> {
    let Some(settings) = volume_settings(environment)? else {
        return Ok(None);
    };
    Ok(Some(VolumeManagerSettings {
        bucket: required(settings.bucket, BUCKET)?,
        key_prefix: required(settings.key_prefix, KEY_PREFIX)?,
        region: required(settings.region, REGION)?,
    }))
}

/// [`volume_settings`] for the credential authority. No value stands in for a
/// missing one.
///
/// # Errors
///
/// As [`volume_settings`], and when volumes are on without a bucket, a key
/// prefix or a role.
pub fn volume_authority_settings(
    environment: &impl Environment,
) -> Result<Option<VolumeAuthoritySettings>, VolumeSettingsError> {
    let Some(settings) = volume_settings(environment)? else {
        return Ok(None);
    };
    Ok(Some(VolumeAuthoritySettings {
        bucket: required(settings.bucket, BUCKET)?,
        key_prefix: required(settings.key_prefix, KEY_PREFIX)?,
        role_arn: required(settings.role_arn, ROLE_ARN)?,
    }))
}

fn required(value: Option<String>, name: &'static str) -> Result<String, VolumeSettingsError> {
    value.ok_or(VolumeSettingsError::Missing(name))
}

#[cfg(test)]
mod tests;
