//! Limiter constructors for tests, here and in other crates.

use std::collections::BTreeSet;
use std::time::Duration;

use pplx_space_feature_flags::FeatureFlagClient;

use super::{ClientConcurrencyConfig, ClientConcurrencyLimiter, Mode};

pub(crate) fn known_set(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|s| s.to_string()).collect()
}

pub(crate) fn limiter_with(config: ClientConcurrencyConfig) -> ClientConcurrencyLimiter {
    ClientConcurrencyLimiter::with_config(config, FeatureFlagClient::disabled())
}

pub(crate) const HOLD: Duration = Duration::from_secs(60);

pub fn redis_limiter(url: &str, config: ClientConcurrencyConfig) -> ClientConcurrencyLimiter {
    limiter_with(ClientConcurrencyConfig {
        redis_url: Some(url.to_string()),
        ..config
    })
}

/// An enforce-mode config keyed to a single allowlisted `client`, sized so one
/// slot fills the per-client and unspecified caps.
pub fn tight_enforce(client: &str) -> ClientConcurrencyConfig {
    ClientConcurrencyConfig {
        mode: Mode::Enforce,
        max_in_flight_per_client: 1,
        max_in_flight_unspecified: 1,
        known_clients: known_set(&[client]),
        max_hold: HOLD,
        redis_url: None,
    }
}
