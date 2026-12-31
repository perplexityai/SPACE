//! The list of the calls that are not guarded yet.

use std::path::Path;

use serde::Deserialize;

use crate::context::{LoadError, parse_toml};

pub const ALLOWLIST_FILE: &str = "must-finish-allowlist.toml";

/// The list, empty without its file.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Allowlist {
    #[serde(default)]
    pub allow: Vec<Entry>,
}

/// One call. `file` and `function` name it; the rest is a record.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub file: String,
    /// The path inside the file, such as `linux::Device::build`.
    pub function: String,
    /// The line when the entry was made. Lines move, so it is not matched.
    pub line: usize,
    #[serde(rename = "crate")]
    pub krate: String,
    /// What a drop partway would leave behind.
    pub resource: String,
    /// The CODEOWNERS entry, or the area of the crate.
    pub owner: String,
    /// `YYYY-MM-DD`. It is not enforced.
    pub fix_by: String,
}

impl Allowlist {
    pub fn load(path: &Path) -> Result<Self, LoadError> {
        parse_toml(path)
    }
}

impl Entry {
    pub(super) fn key(&self) -> (String, String) {
        (self.file.clone(), self.function.clone())
    }

    /// What is wrong with the record, if anything.
    pub(super) fn problem(&self) -> Option<String> {
        if self.resource.trim().is_empty() {
            return Some("resource is empty".to_owned());
        }
        if self.owner.trim().is_empty() {
            return Some("owner is empty".to_owned());
        }
        let date = self.fix_by.as_bytes();
        let shaped = date.len() == 10
            && date.iter().enumerate().all(|(index, byte)| match index {
                4 | 7 => *byte == b'-',
                _ => byte.is_ascii_digit(),
            });
        (!shaped).then(|| "fix_by must be YYYY-MM-DD".to_owned())
    }
}
