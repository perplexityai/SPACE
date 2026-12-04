//! The activation idle-age distribution and the dormant activation counter,
//! which a successful activation records.

use pplx_space_metrics_emit::{counter, distribution, tag};
use pplx_space_substrate::metrics::sandbox::api::{SandboxApiMetricIdentity, api_identity_tags};

pub const DORMANT_ACTIVATION_THRESHOLD_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DormantActivationAgeSource {
    LastUsedAt,
    UpdatedAt,
}

impl DormantActivationAgeSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LastUsedAt => "last_used_at",
            Self::UpdatedAt => "updated_at",
        }
    }
}

impl std::fmt::Display for DormantActivationAgeSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum DormantActivationAgeBucket {
    SevenToTenDays,
    TenToFourteenDays,
    FourteenToTwentyDays,
    TwentyToThirtyDays,
    ThirtyToSixtyDays,
    SixtyToNinetyDays,
    NinetyDaysPlus,
}

impl DormantActivationAgeBucket {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SevenToTenDays => "7d_10d",
            Self::TenToFourteenDays => "10d_14d",
            Self::FourteenToTwentyDays => "14d_20d",
            Self::TwentyToThirtyDays => "20d_30d",
            Self::ThirtyToSixtyDays => "30d_60d",
            Self::SixtyToNinetyDays => "60d_90d",
            Self::NinetyDaysPlus => "90d_plus",
        }
    }
}

impl std::fmt::Display for DormantActivationAgeBucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub struct DormantActivation<'a> {
    pub identity: SandboxApiMetricIdentity,
    pub action: &'a str,
    pub from_lifecycle: &'a str,
    pub idle_age_secs: u64,
    pub age_source: DormantActivationAgeSource,
}

/// Record one successful sandbox activation's idle age. Every sample feeds
/// the ungated `sandbox.api.activation_idle_age_secs` distribution — the
/// sub-threshold mass is what sizes archival-TTL candidates, so the exact age
/// must not be gated or bucketed away. Samples older than
/// [`DORMANT_ACTIVATION_THRESHOLD_SECS`] additionally increment the bucketed
/// `sandbox.api.dormant_activation` counter.
pub fn dormant_activation(sample: DormantActivation<'_>) {
    distribution(
        "sandbox.api.activation_idle_age_secs",
        sample.idle_age_secs as f64,
        &activation_idle_age_tags(&sample),
    );
    if let Some(bucket) = dormant_activation_age_bucket(sample.idle_age_secs) {
        counter(
            "sandbox.api.dormant_activation",
            1,
            &dormant_activation_tags(&sample, bucket),
        );
    }
}

fn dormant_activation_age_bucket(idle_age_secs: u64) -> Option<DormantActivationAgeBucket> {
    if idle_age_secs <= DORMANT_ACTIVATION_THRESHOLD_SECS {
        return None;
    }

    let days = idle_age_secs / (24 * 60 * 60);
    match days {
        7..=9 => Some(DormantActivationAgeBucket::SevenToTenDays),
        10..=13 => Some(DormantActivationAgeBucket::TenToFourteenDays),
        14..=19 => Some(DormantActivationAgeBucket::FourteenToTwentyDays),
        20..=29 => Some(DormantActivationAgeBucket::TwentyToThirtyDays),
        30..=59 => Some(DormantActivationAgeBucket::ThirtyToSixtyDays),
        60..=89 => Some(DormantActivationAgeBucket::SixtyToNinetyDays),
        _ => Some(DormantActivationAgeBucket::NinetyDaysPlus),
    }
}

fn activation_idle_age_tags(sample: &DormantActivation<'_>) -> Vec<String> {
    let mut tags = api_identity_tags(sample.identity);
    tags.push(tag("action", sample.action));
    tags.push(tag("from_lifecycle", sample.from_lifecycle));
    tags.push(tag("age_source", sample.age_source));
    tags
}

fn dormant_activation_tags(
    sample: &DormantActivation<'_>,
    bucket: DormantActivationAgeBucket,
) -> Vec<String> {
    let mut tags = activation_idle_age_tags(sample);
    tags.push(tag("idle_age_bucket", bucket));
    tags
}
