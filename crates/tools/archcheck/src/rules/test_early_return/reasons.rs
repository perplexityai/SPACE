//! Every listed early return says why it is tolerated.

use std::collections::BTreeMap;

use super::RULE;
use crate::{
    baseline::BASELINE_FILE,
    config::TestEarlyReturnConfig,
    context::Context,
    finding::{Finding, Location},
};

type Reasons = BTreeMap<String, BTreeMap<String, String>>;

pub(super) fn check(ctx: &Context, config: &TestEarlyReturnConfig) -> Vec<Finding> {
    let (Some(file), Some(text)) = (&config.reasons, &ctx.early_return_reasons) else {
        return Vec::new();
    };
    let listed: Vec<(&str, &str)> = ctx
        .baseline
        .identities(RULE)
        .map(|table| table.iter().collect())
        .unwrap_or_default();
    compare(&listed, text)
        .into_iter()
        .map(|(behaviour, path, detail)| {
            let mode = if behaviour == STALE {
                config.stale_entries.mode
            } else {
                config.no_crossing.mode
            };
            Finding {
                rule: RULE,
                instance: None,
                behaviour,
                detail: format!(
                    "{detail} Exceptions are owned by {} and expire {}.",
                    config.owner, config.expires
                ),
                mode,
                location: Location {
                    path: file.clone(),
                    line: 1,
                },
                path,
            }
        })
        .collect()
}

const MISSING: &str = "missing_reason";
const STALE: &str = "stale_reason";

/// Each listed entry without a reason, and each reason without an entry.
fn compare(listed: &[(&str, &str)], text: &str) -> Vec<(&'static str, String, String)> {
    let reasons: Reasons = match toml::from_str(text) {
        Ok(reasons) => reasons,
        Err(error) => {
            return vec![(
                MISSING,
                BASELINE_FILE.to_owned(),
                format!(": the reasons file does not parse: {error}."),
            )];
        }
    };
    let mut findings = Vec::new();
    for &(path, identity) in listed {
        let reason = reasons.get(path).and_then(|file| file.get(identity));
        if reason.is_none_or(|reason| reason.trim().is_empty()) {
            findings.push((
                MISSING,
                path.to_owned(),
                format!(": `{identity}` is listed without a reason."),
            ));
        }
    }
    for (path, entries) in &reasons {
        for identity in entries.keys() {
            if !listed.contains(&(path.as_str(), identity.as_str())) {
                findings.push((
                    STALE,
                    path.clone(),
                    format!(": the reason for `{identity}` has no listed entry. Remove it."),
                ));
            }
        }
    }
    findings
}

#[cfg(test)]
mod tests;
