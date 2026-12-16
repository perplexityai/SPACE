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
) -> Result<Option<LimitsStoreConfig>, LimitsStoreConfigError> {
    LimitsStoreConfig::from_environment(&Vars(
        vars.iter()
            .map(|(name, value)| (*name, OsString::from(value)))
            .collect(),
    ))
}

fn store(deployments: &[&str]) -> Option<LimitsStoreConfig> {
    Some(LimitsStoreConfig {
        configmap: "space-api-rate-limits".to_owned(),
        deployments: deployments.iter().map(|name| (*name).to_owned()).collect(),
    })
}

#[test]
fn the_settings_resolve_per_variable() {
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
        assert_eq!(config(&vars), Ok(expected), "{vars:?}");
    }
}

#[test]
fn a_deployment_list_naming_none_is_an_error() {
    let error = config(&[
        (CONFIGMAP_ENV, "space-api-rate-limits"),
        (DEPLOYMENTS_ENV, " , "),
    ])
    .expect_err("no Deployment");
    assert_eq!(
        error.to_string(),
        "SPACE_API_RATE_LIMITS_DEPLOYMENTS: names no Deployment"
    );
}
