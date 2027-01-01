//! Validated DNS host names.
//!
//! `DomainName` is a lowercased host name of at least two labels; parsing
//! trims surrounding whitespace and trailing dots. `WildcardDomainName` is a
//! `*.suffix` pattern that matches names one or more labels below its suffix,
//! or a `*.*.suffix` pattern that matches names two or more labels below it.

#[cfg(feature = "serde")]
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use std::fmt;
use std::str::FromStr;

#[derive(Debug, thiserror::Error)]
pub enum DomainNameParseError {
    #[error("domain '{0}' must be a valid DNS name")]
    InvalidDomain(String),
    #[error("wildcard domain '{0}' must be in the form *.example.com or *.*.example.com")]
    InvalidWildcardDomain(String),
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DomainName(String);

impl DomainName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for DomainName {
    type Err = DomainNameParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        normalize_domain(value)
            .map(Self)
            .ok_or_else(|| DomainNameParseError::InvalidDomain(value.to_string()))
    }
}

impl fmt::Display for DomainName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(feature = "serde")]
impl Serialize for DomainName {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for DomainName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct WildcardDomainName {
    suffix: DomainName,
    depth: WildcardDepth,
}

/// How many labels a name needs below the suffix: `*.` takes one or more,
/// `*.*.` two or more. No other `*` placement parses.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum WildcardDepth {
    OneOrMore,
    TwoOrMore,
}

impl WildcardDomainName {
    /// Whether this is the `*.*.suffix` form.
    pub fn requires_two_labels(&self) -> bool {
        self.depth == WildcardDepth::TwoOrMore
    }

    pub fn matches(&self, domain: &str) -> bool {
        domain
            .parse::<DomainName>()
            .is_ok_and(|domain| self.matches_domain_name(&domain))
    }

    pub fn matches_domain_name(&self, domain: &DomainName) -> bool {
        // A parsed name has no empty labels, so a non-empty prefix holds one
        // label per dot plus one.
        let Some(prefix) = domain
            .as_str()
            .strip_suffix(self.suffix.as_str())
            .and_then(|prefix| prefix.strip_suffix('.'))
            .filter(|prefix| !prefix.is_empty())
        else {
            return false;
        };
        match self.depth {
            WildcardDepth::OneOrMore => true,
            WildcardDepth::TwoOrMore => prefix.contains('.'),
        }
    }
}

impl FromStr for WildcardDomainName {
    type Err = DomainNameParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = || DomainNameParseError::InvalidWildcardDomain(value.to_string());
        let rest = value.strip_prefix("*.").ok_or_else(invalid)?;
        let (depth, suffix) = match rest.strip_prefix("*.") {
            Some(suffix) => (WildcardDepth::TwoOrMore, suffix),
            None => (WildcardDepth::OneOrMore, rest),
        };
        let suffix = DomainName::from_str(suffix).map_err(|_| invalid())?;
        Ok(Self { suffix, depth })
    }
}

impl fmt::Display for WildcardDomainName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stars = match self.depth {
            WildcardDepth::OneOrMore => "*.",
            WildcardDepth::TwoOrMore => "*.*.",
        };
        write!(formatter, "{stars}{}", self.suffix)
    }
}

#[cfg(feature = "serde")]
impl Serialize for WildcardDomainName {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

#[cfg(feature = "serde")]
impl<'de> Deserialize<'de> for WildcardDomainName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer)?
            .parse()
            .map_err(de::Error::custom)
    }
}

fn normalize_domain(value: &str) -> Option<String> {
    let value = value.trim().trim_end_matches('.').to_ascii_lowercase();
    if value.is_empty() || value.len() > 253 || value.contains('*') {
        return None;
    }
    let labels = value.split('.').collect::<Vec<_>>();
    if labels.len() < 2 {
        return None;
    }
    if labels.iter().all(|label| valid_domain_label(label)) {
        Some(value)
    } else {
        None
    }
}

fn valid_domain_label(label: &str) -> bool {
    if label.is_empty() || label.len() > 63 {
        return false;
    }
    let bytes = label.as_bytes();
    bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
}

#[cfg(test)]
mod tests;
