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
    #[serde(default)]
    pub allow_caller: Vec<CallerEntry>,
    #[serde(default)]
    pub unfinished_caller: Vec<UnfinishedCaller>,
    #[serde(default)]
    pub unseen_call: Vec<UnseenCall>,
}

/// The file, the function a call is in, and what it calls.
pub(super) type CallerKey = (String, String, String);

/// One production method call of a future that must finish that the rule does
/// not see, because it cannot tell the receiver's type. A compiler lint found
/// them: the rule cannot find a new one. This part only shrinks.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnseenCall {
    pub file: String,
    /// The function the call is in.
    pub function: String,
    /// The call, such as `Device::stop`.
    pub callee: String,
}

impl UnseenCall {
    pub(super) fn key(&self) -> CallerKey {
        (
            self.file.clone(),
            self.function.clone(),
            self.callee.clone(),
        )
    }
}

/// One call whose future could be dropped before the rule existed. Like
/// `allow`, this part only shrinks.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnfinishedCaller {
    pub file: String,
    /// The function the call is in.
    pub function: String,
    pub callee: String,
    /// The line when the entry was made. Lines move, so it is not matched.
    pub line: usize,
    pub owner: String,
    /// `YYYY-MM-DD`. It is not enforced.
    pub fix_by: String,
}

impl UnfinishedCaller {
    pub(super) fn key(&self) -> CallerKey {
        (
            self.file.clone(),
            self.function.clone(),
            self.callee.clone(),
        )
    }
}

/// One place where test code drops such a future on purpose. This part only
/// shrinks too.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerEntry {
    pub file: String,
    /// The function the call is in, such as `tests::a_dropped_stop`.
    pub function: String,
    /// The call, such as `Device::stop`.
    pub callee: String,
    /// Why the test drops it.
    pub reason: String,
}

impl CallerEntry {
    pub(super) fn key(&self) -> CallerKey {
        (
            self.file.clone(),
            self.function.clone(),
            self.callee.clone(),
        )
    }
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
