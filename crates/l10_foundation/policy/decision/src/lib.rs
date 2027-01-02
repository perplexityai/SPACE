//! Synchronous decisions over explicit operations. No I/O or ambient authority.
//! A decision describes intent; the caller must still bind the checked resource
//! to the operation and enforce restrictions on any descendants.
//!
//! ```
//! use pplx_space_policy_decision::{Action, Decision, PathPolicy, Target};
//! let reports = std::path::Path::new(if cfg!(windows) { r"C:\reports" } else { "/reports" });
//! let mut base = PathPolicy::default();
//! base.add(Action::Read, Target::Tree, reports, Decision::Allow)?;
//! let mut command = PathPolicy::default();
//! command.add(Action::Read, Target::Exact, reports.join("a"), Decision::Allow)?;
//! let profile = base.restrict(&command);
//! assert_eq!(profile.evaluate(Action::Read, reports.join("a")), Decision::Allow);
//! assert_eq!(profile.evaluate(Action::Read, reports.join("b")), Decision::Deny);
//! # Ok::<(), pplx_space_policy_decision::InvalidRule>(())
//! ```
#![forbid(unsafe_code)]

use std::path::{Component, Path, PathBuf};

/// Only Allow authorizes an effect. AskUser requires a separate trusted resolver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum Decision {
    Allow,
    AskUser,
    Deny,
}

impl Decision {
    /// Combine independent constraints. A hard denial never produces a prompt.
    pub const fn intersect(self, other: Self) -> Self {
        match (self, other) {
            (Self::Deny, _) | (_, Self::Deny) => Self::Deny,
            (Self::AskUser, _) | (_, Self::AskUser) => Self::AskUser,
            (Self::Allow, Self::Allow) => Self::Allow,
        }
    }
}

/// A domain keeps its own denial reason. Only a gap can take independent
/// authority; an approval requirement is a constraint, not a gap.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use]
pub enum Evidence<D> {
    Prohibited(D),
    ApprovalRequired,
    Permitted,
    Missing,
}

impl<D> Evidence<D> {
    pub fn supplement(self, independent: Self) -> Self {
        match (self, independent) {
            (blocked @ Self::Prohibited(_), _) | (_, blocked @ Self::Prohibited(_)) => blocked,
            (Self::ApprovalRequired, _) | (_, Self::ApprovalRequired) => Self::ApprovalRequired,
            (Self::Permitted, _) | (_, Self::Permitted) => Self::Permitted,
            _ => Self::Missing,
        }
    }

    pub fn decision(self) -> Decision {
        match self {
            Self::Prohibited(_) | Self::Missing => Decision::Deny,
            Self::ApprovalRequired => Decision::AskUser,
            Self::Permitted => Decision::Allow,
        }
    }
}

/// A replacement masks its parent even after expiry. Absence alone inherits.
pub fn replacement<T, Clock: Ord>(
    value: Option<T>,
    disabled: T,
    prohibited: bool,
    expires: Option<Clock>,
    now: Clock,
) -> Option<T> {
    if prohibited || (value.is_some() && expires.is_some_and(|end| end <= now)) {
        Some(disabled)
    } else {
        value
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Action {
    Read,
    Write,
    Execute,
    /// Confirm that a directory exists without listing or creating it.
    CheckDirectory,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Target {
    Exact,
    /// Includes the directory itself. The caller verifies the root is a directory.
    Tree,
}

#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum InvalidRule {
    #[error("expected an absolute path without parent traversal or NUL")]
    InvalidPath,
}

#[derive(Clone, Debug)]
struct Rule {
    action: Action,
    target: Target,
    path: PathBuf,
    decision: Decision,
}

/// Default deny. Matching rules compose as Deny > AskUser > Allow, regardless
/// of insertion order. Paths use native platform semantics, not URL semantics.
/// This lexical check does not resolve symlinks, mounts or hard links.
#[derive(Clone, Debug, Default)]
pub struct PathPolicy {
    rules: Vec<Rule>,
}

/// Check a path before resolving a grant against the local filesystem.
pub fn valid_path(path: &Path) -> bool {
    path.is_absolute()
        && !path.as_os_str().as_encoded_bytes().contains(&0)
        && !path.components().any(|part| part == Component::ParentDir)
}

impl PathPolicy {
    pub fn add(
        &mut self,
        action: Action,
        target: Target,
        path: impl Into<PathBuf>,
        decision: Decision,
    ) -> Result<(), InvalidRule> {
        let path = path.into();
        if !valid_path(&path) {
            return Err(InvalidRule::InvalidPath);
        }
        self.rules.push(Rule {
            action,
            target,
            path,
            decision,
        });
        Ok(())
    }

    pub fn evaluate(&self, action: Action, path: impl AsRef<Path>) -> Decision {
        self.evidence(action, path).decision()
    }

    /// Omitted limits inherit. An explicit empty limit grants nothing.
    pub fn evaluate_with_limits<'a>(
        &self,
        action: Action,
        path: impl AsRef<Path>,
        limits: impl IntoIterator<Item = &'a Self>,
    ) -> Decision {
        let path = path.as_ref();
        let mut decision = self.evaluate(action, path);
        for limit in limits {
            if decision == Decision::Deny {
                break;
            }
            decision = decision.intersect(limit.evaluate(action, path));
        }
        decision
    }

    pub fn evidence(
        &self,
        action: Action,
        path: impl AsRef<Path>,
    ) -> Evidence<Option<InvalidRule>> {
        match self.matching_decision(action, path) {
            Err(error) => Evidence::Prohibited(Some(error)),
            Ok(Some(Decision::Deny)) => Evidence::Prohibited(None),
            Ok(Some(Decision::AskUser)) => Evidence::ApprovalRequired,
            Ok(Some(Decision::Allow)) => Evidence::Permitted,
            Ok(None) => Evidence::Missing,
        }
    }

    /// Only Ok(None) is a permission gap. Neither invalid input nor an
    /// explicit denial can be filled by a separate source of authority.
    pub fn matching_decision(
        &self,
        action: Action,
        path: impl AsRef<Path>,
    ) -> Result<Option<Decision>, InvalidRule> {
        let path = path.as_ref();
        if !valid_path(path) {
            return Err(InvalidRule::InvalidPath);
        }
        Ok(self
            .rules
            .iter()
            .filter(|rule| {
                rule.action == action
                    && match rule.target {
                        // Initial launch grants require the approved spelling.
                        // A redundant separator must never hide a deny or ask.
                        Target::Exact
                            if action == Action::Execute && rule.decision == Decision::Allow =>
                        {
                            path.as_os_str() == rule.path.as_os_str()
                        }
                        Target::Exact => path == rule.path,
                        Target::Tree => path.starts_with(&rule.path),
                    }
            })
            .map(|rule| rule.decision)
            .reduce(Decision::intersect))
    }

    /// Additional restrictions never mutate the base. An empty overlay
    /// denies every action; omit the overlay to inherit the original policy.
    pub fn restrict<'a>(&'a self, limits: &'a Self) -> Restricted<'a> {
        Restricted { base: self, limits }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Restricted<'a> {
    base: &'a PathPolicy,
    limits: &'a PathPolicy,
}

impl Restricted<'_> {
    pub fn evaluate(&self, action: Action, path: impl AsRef<Path>) -> Decision {
        self.base.evaluate_with_limits(action, path, [self.limits])
    }
}

#[cfg(test)]
mod tests;
