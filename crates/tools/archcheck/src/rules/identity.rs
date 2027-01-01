//! A shrink-only list of named violations: each entry is one violation's
//! identity, so that fixing one does not make room for another.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    baseline::{BASELINE_FILE, Baseline},
    config::{BaseArchitecture, Mode},
    context::Context,
    finding::{Finding, Location},
};

const NO_CROSSING: &str = "no_crossing";
const NO_NEW_ENTRIES: &str = "no_new_entries";
const STALE_ENTRIES: &str = "stale_entries";

/// A violation: its file, the identity an entry names it by, and its line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Violation {
    pub path: String,
    pub identity: String,
    pub line: usize,
}

/// One rule's list: how to report it and what each behaviour does.
pub(crate) struct Ratchet<'a> {
    pub rule: &'static str,
    pub owner: &'a str,
    pub expires: &'a str,
    /// What to do instead of adding an entry.
    pub fix: &'static str,
    pub no_crossing: Mode,
    pub no_new_entries: Mode,
    pub stale_entries: Mode,
}

/// Numbers violations of one identity in one file, in order of appearance:
/// `identity`, then `identity #2`, so that a second one needs its own entry.
pub(crate) fn number(mut violations: Vec<Violation>) -> Vec<Violation> {
    let mut seen: BTreeMap<(String, String), usize> = BTreeMap::new();
    for violation in &mut violations {
        let count = seen
            .entry((violation.path.clone(), violation.identity.clone()))
            .or_default();
        *count += 1;
        if *count > 1 {
            violation.identity = format!("{} #{count}", violation.identity);
        }
    }
    violations
}

impl Ratchet<'_> {
    pub(crate) fn check(&self, ctx: &Context, violations: &[Violation]) -> Vec<Finding> {
        let table = ctx.baseline.identities(self.rule);
        let listed =
            |path: &str, identity: &str| table.is_some_and(|table| table.contains(path, identity));
        let mut findings = Vec::new();
        for violation in violations {
            if !listed(&violation.path, &violation.identity) {
                findings.push(self.finding(
                    NO_CROSSING,
                    self.no_crossing,
                    &violation.path,
                    violation.line,
                    format!(
                        ": `{}` has no entry in [{}] of {BASELINE_FILE}. {}.",
                        violation.identity, self.rule, self.fix
                    ),
                ));
            }
        }
        let Some(table) = table else {
            return findings;
        };
        let found: BTreeSet<(&str, &str)> = violations
            .iter()
            .map(|violation| (violation.path.as_str(), violation.identity.as_str()))
            .collect();
        let base = ctx.base_baseline.identities(self.rule).ok();
        // Without the base's copy of the table, the pull request that adds the
        // rule seeds it.
        let seeding = matches!(base, Some(None)) && !self.on_base(ctx);
        for (path, identity) in table.iter() {
            let line = table.line(path, identity).unwrap_or(1);
            let entry = |behaviour, mode, detail| {
                let mut finding = self.finding(behaviour, mode, path, line, detail);
                finding.location.path = BASELINE_FILE.to_owned();
                finding
            };
            if !found.contains(&(path, identity)) {
                findings.push(entry(
                    STALE_ENTRIES,
                    self.stale_entries,
                    format!(
                        ": `{identity}` is gone. Remove its entry from [{}].",
                        self.rule
                    ),
                ));
            }
            let in_base = |path: &str| {
                base.flatten()
                    .is_some_and(|base| base.get(path).is_some_and(|set| set.contains(identity)))
            };
            let moved = ctx
                .renames
                .as_ref()
                .and_then(|renames| renames.source(path))
                .is_some_and(&in_base);
            if base.is_some() && !in_base(path) && !moved {
                let (mode, why) = if seeding {
                    (
                        Mode::Advisory,
                        "this pull request seeds the table; review it",
                    )
                } else {
                    (self.no_new_entries, self.fix)
                };
                findings.push(entry(
                    NO_NEW_ENTRIES,
                    mode,
                    format!(
                        ": `{identity}` is in [{}] but not in the base branch's copy: {why}.",
                        self.rule
                    ),
                ));
            }
        }
        findings
    }

    /// Whether the base branch's `ARCHITECTURE.toml` configures the rule; true
    /// when unknown, so that nothing is seeded by accident.
    fn on_base(&self, ctx: &Context) -> bool {
        match &ctx.base_architecture {
            BaseArchitecture::NotGiven => false,
            BaseArchitecture::Loaded(base) => base.identity_rules.as_ref().map_or(true, |rules| {
                rules.as_ref().is_some_and(|r| r.contains(self.rule))
            }),
        }
    }

    fn finding(
        &self,
        behaviour: &'static str,
        mode: Mode,
        path: &str,
        line: usize,
        detail: String,
    ) -> Finding {
        Finding {
            rule: self.rule,
            instance: None,
            behaviour,
            path: path.to_owned(),
            detail: format!(
                "{detail} Exceptions are owned by {} and expire {}.",
                self.owner, self.expires
            ),
            mode,
            location: Location {
                path: path.to_owned(),
                line,
            },
        }
    }

    /// Keeps the listed entries that still name a violation and adds none.
    pub(crate) fn update_baseline(
        &self,
        ctx: &Context,
        violations: &[Violation],
        out: &mut Baseline,
    ) {
        let Some(table) = ctx.baseline.identities(self.rule) else {
            return;
        };
        let out = out.identities_mut(self.rule);
        for violation in violations {
            if table.contains(&violation.path, &violation.identity) {
                out.insert(&violation.path, &violation.identity);
            }
        }
    }
}
