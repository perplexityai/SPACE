use std::{collections::HashMap, ffi::OsString};

use super::*;

struct Vars(HashMap<&'static str, OsString>);

impl Environment for Vars {
    fn var_os(&self, name: &str) -> Option<OsString> {
        self.0.get(name).cloned()
    }
}

fn config(
    vars: &[(&'static str, &str)],
) -> Result<RequestRateLimitConfig, RequestRateLimitConfigError> {
    RequestRateLimitConfig::from_environment(&Vars(
        vars.iter()
            .map(|(name, value)| (*name, OsString::from(value)))
            .collect(),
    ))
}

const LIMITS: &str = r#"{"default": 800, "POST /v1/sandboxes": 200}"#;

fn limits() -> RequestRateLimits {
    RequestRateLimits::parse(LIMITS).expect("valid")
}

#[test]
fn the_settings_resolve_per_variable() {
    let url = Some("redis://valkey:6379".to_owned());
    for (vars, expected) in [
        // Nothing set is off.
        (vec![], RequestRateLimitConfig::default()),
        // Off reads nothing else, so a bad document doesn't matter.
        (
            vec![
                (MODE_ENV, "off"),
                (LIMITS_ENV, "not json"),
                (STORE_URL_ENV, "x"),
            ],
            RequestRateLimitConfig::default(),
        ),
        (
            vec![(MODE_ENV, " "), (LIMITS_ENV, LIMITS)],
            RequestRateLimitConfig::default(),
        ),
        // On with everything set.
        (
            vec![
                (MODE_ENV, "enforce"),
                (STORE_URL_ENV, " redis://valkey:6379 "),
                (LIMITS_ENV, LIMITS),
            ],
            RequestRateLimitConfig {
                mode: RateLimitMode::Enforce,
                store_url: url.clone(),
                limits: limits(),
            },
        ),
        // Blank limits are the default limits; a blank URL is no store.
        (
            vec![
                (MODE_ENV, "observe"),
                (STORE_URL_ENV, "  "),
                (LIMITS_ENV, " \n"),
            ],
            RequestRateLimitConfig {
                mode: RateLimitMode::Observe,
                store_url: None,
                limits: RequestRateLimits::default(),
            },
        ),
        (
            vec![
                (MODE_ENV, "observe"),
                (STORE_URL_ENV, "redis://valkey:6379"),
            ],
            RequestRateLimitConfig {
                mode: RateLimitMode::Observe,
                store_url: url,
                limits: RequestRateLimits::default(),
            },
        ),
    ] {
        assert_eq!(config(&vars).expect("valid"), expected, "{vars:?}");
    }
}

#[test]
fn a_setting_that_does_not_parse_names_its_variable() {
    for (vars, var) in [
        (vec![(MODE_ENV, "on")], MODE_ENV),
        (vec![(MODE_ENV, "enforce"), (LIMITS_ENV, "[]")], LIMITS_ENV),
        (
            vec![
                (MODE_ENV, "observe"),
                (LIMITS_ENV, r#"{"POST /v1/sandboxes": 0}"#),
            ],
            LIMITS_ENV,
        ),
    ] {
        let error = config(&vars).expect_err("invalid");
        assert_eq!(error.var(), var, "{vars:?}");
        assert!(
            error.to_string().starts_with(&format!("{var}: ")),
            "{error}"
        );
    }
}

#[cfg(unix)]
#[test]
fn a_value_that_is_not_unicode_is_an_error() {
    use std::os::unix::ffi::OsStringExt as _;
    let env = Vars(HashMap::from([
        (MODE_ENV, OsString::from("enforce")),
        (LIMITS_ENV, OsString::from_vec(vec![0xff])),
    ]));
    let error = RequestRateLimitConfig::from_environment(&env).expect_err("not Unicode");
    assert!(
        matches!(
            error,
            RequestRateLimitConfigError::NotUnicode { var: LIMITS_ENV }
        ),
        "{error}"
    );
}

fn store_config(
    vars: &[(&'static str, &str)],
) -> Result<Option<LimitsStoreConfig>, RequestRateLimitConfigError> {
    LimitsStoreConfig::from_environment(&Vars(
        vars.iter()
            .map(|(name, value)| (*name, OsString::from(value)))
            .collect(),
    ))
}

fn store(deployments: &[&str]) -> Option<LimitsStoreConfig> {
    Some(
        LimitsStoreConfig::new(
            "space-api-rate-limits",
            deployments.iter().map(|name| (*name).to_owned()).collect(),
        )
        .expect("names a Deployment"),
    )
}

#[test]
fn the_editor_settings_resolve_per_variable() {
    for (vars, expected) in [
        // No ConfigMap is no store, whatever else is set.
        (vec![], None),
        (vec![(CONFIGMAP_ENV, " "), (DEPLOYMENTS_ENV, ",")], None),
        // Just the ConfigMap rotates space-api.
        (
            vec![(CONFIGMAP_ENV, " space-api-rate-limits ")],
            store(&["space-api"]),
        ),
        (
            vec![
                (CONFIGMAP_ENV, "space-api-rate-limits"),
                (DEPLOYMENTS_ENV, " "),
            ],
            store(&["space-api"]),
        ),
        (
            vec![
                (CONFIGMAP_ENV, "space-api-rate-limits"),
                (DEPLOYMENTS_ENV, " space-api , space-api-canary,"),
            ],
            store(&["space-api", "space-api-canary"]),
        ),
    ] {
        assert_eq!(store_config(&vars).expect("valid"), expected, "{vars:?}");
    }
}

#[test]
fn a_deployment_list_naming_none_is_an_error() {
    let error = store_config(&[
        (CONFIGMAP_ENV, "space-api-rate-limits"),
        (DEPLOYMENTS_ENV, " , "),
    ])
    .expect_err("no Deployment");
    assert!(matches!(error, RequestRateLimitConfigError::NoDeployments));
    assert_eq!(
        error.to_string(),
        "SPACE_API_RATE_LIMITS_DEPLOYMENTS: names no Deployment"
    );
}
