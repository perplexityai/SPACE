//! The rollout controller's settings, read once at startup on every replica.
//! The defaults suit test and experimental clusters; no production values are
//! approved. The timings are read only with the switch on, so an install that
//! doesn't run the loop never fails on them.

use std::ffi::OsString;
use std::time::Duration;

use pplx_space_env_vars::{Environment, parse_env_flag};
use pplx_space_firewall_rules_model::MILESTONE_ONE_MANAGER_EPOCH;
use pplx_space_firewall_rules_store::{
    CheckPolicy, CheckPolicyError, MAX_LEASE, OfflineSkipPolicy, clamp_lease,
};

use super::Config;

#[cfg(test)]
mod tests;

pub(crate) const ENABLED_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_ENABLED";
const TICK_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_TICK_SECS";
const LEASE_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_LEASE_SECS";
const FIRST_CHECK_IN_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_FIRST_CHECK_IN_SECS";
const ACTIVE_LIMIT_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_ACTIVE_LIMIT";
const REVISIT_IN_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_REVISIT_IN_SECS";
const ATTEMPT_DEADLINE_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_ATTEMPT_DEADLINE_SECS";
const MAX_ATTEMPTS_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_MAX_ATTEMPTS";
const PROOF_MAX_AGE_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_PROOF_MAX_AGE_SECS";
const OFFLINE_SKIP_AFTER_ENV: &str = "SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_AFTER_SECS";
const OFFLINE_SKIP_MAX_PERCENT_ENV: &str =
    "SPACE_FIREWALL_RULES_CONTROLLER_OFFLINE_SKIP_MAX_PERCENT";

const DEFAULT_TICK_SECS: u64 = 5;
const DEFAULT_LEASE_SECS: u64 = 60;
const DEFAULT_FIRST_CHECK_IN_SECS: u64 = 30;
const DEFAULT_ACTIVE_LIMIT: u64 = 2;
const DEFAULT_REVISIT_IN_SECS: u64 = 30;
/// Past the first round's expiry (`FIRST_CHECK_IN` plus `REPORT_MAX_AGE`), so
/// a node that misses it is asked once more uncharged.
const DEFAULT_ATTEMPT_DEADLINE_SECS: u64 = 600;
const DEFAULT_MAX_ATTEMPTS: u64 = 3;
const DEFAULT_PROOF_MAX_AGE_SECS: u64 = 600;
/// Off: skipping lets completion adopt a revision some targets never proved,
/// and a skipped node that returns after completion converges only with
/// node-ctl's periodic refetch, so an operator turns it on. 600, ten minutes
/// past a node's status going stale, is the suggested value: well past
/// node-ctl's publication interval and a control-plane restart, so a node
/// that's only slow or restarting isn't skipped, and short enough that a dead
/// node holds a rollout for minutes, not until an operator notices.
const DEFAULT_OFFLINE_SKIP_AFTER_SECS: u64 = 0;
/// Enough for a node or two lost during a rollout across a small fleet, and
/// far short of what a control-plane outage would make look offline.
const DEFAULT_OFFLINE_SKIP_MAX_PERCENT: u64 = 10;

/// A setting that can't run the controller, named so the operator can fix it.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{ENABLED_ENV} must be on or off, got {value:?}")]
    Switch { value: OsString },
    #[error("{setting} must be a positive whole number, got {value:?}")]
    NotPositive {
        setting: &'static str,
        value: OsString,
    },
    /// The store would clamp it silently.
    #[error("{LEASE_ENV} must be at most {} seconds", MAX_LEASE.as_secs())]
    LeaseTooLong,
    #[error("{setting} must be a whole number, got {value:?}")]
    NotWhole {
        setting: &'static str,
        value: OsString,
    },
    #[error("{OFFLINE_SKIP_MAX_PERCENT_ENV} must be a whole number from 1 to 100, got {value:?}")]
    NotPercent { value: OsString },
    #[error("{PROOF_MAX_AGE_ENV} is too short for {REVISIT_IN_ENV}: {0}")]
    Policy(#[source] CheckPolicyError),
}

impl Config {
    /// `None` unless [`ENABLED_ENV`] is on. A blank value reads as unset.
    pub(crate) fn from_environment(env: &dyn Environment) -> Result<Option<Self>, ConfigError> {
        if !enabled(env)? {
            return Ok(None);
        }
        let lease = seconds(env, LEASE_ENV, DEFAULT_LEASE_SECS)?;
        if clamp_lease(lease) != lease {
            return Err(ConfigError::LeaseTooLong);
        }
        let policy = CheckPolicy {
            first_check_in: seconds(env, FIRST_CHECK_IN_ENV, DEFAULT_FIRST_CHECK_IN_SECS)?,
            revisit_in: seconds(env, REVISIT_IN_ENV, DEFAULT_REVISIT_IN_SECS)?,
            attempt_deadline: seconds(env, ATTEMPT_DEADLINE_ENV, DEFAULT_ATTEMPT_DEADLINE_SECS)?,
            max_attempts: positive(env, MAX_ATTEMPTS_ENV, DEFAULT_MAX_ATTEMPTS)?,
            proof_max_age: seconds(env, PROOF_MAX_AGE_ENV, DEFAULT_PROOF_MAX_AGE_SECS)?,
        };
        // The rule `check_target` would otherwise refuse at every check.
        policy.validate().map_err(ConfigError::Policy)?;
        Ok(Some(Self {
            tick: seconds(env, TICK_ENV, DEFAULT_TICK_SECS)?,
            lease,
            active_limit: positive(env, ACTIVE_LIMIT_ENV, DEFAULT_ACTIVE_LIMIT)?,
            policy,
            manager_epoch: MILESTONE_ONE_MANAGER_EPOCH,
            offline_skip: offline_skip(env)?,
        }))
    }
}

/// `None` when [`OFFLINE_SKIP_AFTER_ENV`] is 0. The percentage is read, and
/// refused if bad, either way.
fn offline_skip(env: &dyn Environment) -> Result<Option<OfflineSkipPolicy>, ConfigError> {
    let max_percent = match set(env, OFFLINE_SKIP_MAX_PERCENT_ENV) {
        None => DEFAULT_OFFLINE_SKIP_MAX_PERCENT,
        Some(raw) => match raw.to_str().and_then(|value| value.parse::<u64>().ok()) {
            Some(value @ 1..=100) => value,
            _ => return Err(ConfigError::NotPercent { value: raw }),
        },
    };
    let after = match set(env, OFFLINE_SKIP_AFTER_ENV) {
        None => DEFAULT_OFFLINE_SKIP_AFTER_SECS,
        Some(raw) => match raw.to_str().and_then(|value| value.parse::<u64>().ok()) {
            Some(value) => value,
            None => {
                return Err(ConfigError::NotWhole {
                    setting: OFFLINE_SKIP_AFTER_ENV,
                    value: raw,
                });
            }
        },
    };
    Ok((after > 0).then(|| OfflineSkipPolicy {
        after: Duration::from_secs(after),
        max_percent: u8::try_from(max_percent).unwrap_or(100),
    }))
}

/// Read through `var_os`, so a value that isn't Unicode is refused rather
/// than read as unset.
fn set(env: &dyn Environment, setting: &str) -> Option<OsString> {
    env.var_os(setting)
        .filter(|raw| raw.to_str().is_none_or(|value| !value.trim().is_empty()))
}

fn enabled(env: &dyn Environment) -> Result<bool, ConfigError> {
    let Some(raw) = set(env, ENABLED_ENV) else {
        return Ok(false);
    };
    raw.to_str()
        .and_then(parse_env_flag)
        .ok_or(ConfigError::Switch { value: raw })
}

fn positive(
    env: &dyn Environment,
    setting: &'static str,
    default: u64,
) -> Result<u64, ConfigError> {
    let Some(raw) = set(env, setting) else {
        return Ok(default);
    };
    match raw.to_str().and_then(|value| value.parse::<u64>().ok()) {
        Some(value) if value > 0 => Ok(value),
        _ => Err(ConfigError::NotPositive {
            setting,
            value: raw,
        }),
    }
}

fn seconds(
    env: &dyn Environment,
    setting: &'static str,
    default: u64,
) -> Result<Duration, ConfigError> {
    positive(env, setting, default).map(Duration::from_secs)
}
