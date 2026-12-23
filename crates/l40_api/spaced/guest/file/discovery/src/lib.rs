//! Resolves paths and walks directory trees for the guest agents, with the
//! same results on every platform. Every call blocks and runs with the
//! calling thread's credentials.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::Metadata;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use pplx_space_spaced_guest_protocol::proto::operations::{FileInfo, WalkRequest, WalkSummary};
use tonic::Status;

// The host relays at most this many entries and bytes of entry metadata.
const MAX_RESULTS: u32 = 10_000;
const MAX_RESULT_BYTES: usize = 4 * 1024 * 1024;
const MAX_SCANNED: u32 = 200_000;
// Directories found and not read yet. Each holds its path in memory.
const MAX_PENDING_DIRECTORIES: usize = 16_384;
const MAX_PATTERNS: usize = 256;
const MAX_EXCLUDED_NAMES: usize = 1_024;

/// A path with every symlink resolved.
pub struct Canonical {
    pub path: PathBuf,
    pub metadata: Metadata,
    /// Whether `path` is the requested directory or inside it.
    pub contained: Option<bool>,
}

/// Resolves `path`, and compares it with `within` resolved the same way.
pub fn canonicalize(path: &Path, within: Option<&Path>) -> io::Result<Canonical> {
    let path = std::fs::canonicalize(path)?;
    let within = within.map(std::fs::canonicalize).transpose()?;
    Ok(Canonical {
        metadata: std::fs::symlink_metadata(&path)?,
        contained: within.map(|within| path.starts_with(within)),
        path,
    })
}

/// A validated walk.
pub struct Walk {
    patterns: Option<GlobSet>,
    excluded: HashSet<OsString>,
    depth: Option<u32>,
    max_results: u32,
    max_scanned: u32,
}

/// What a walk asks of its platform and its caller.
pub trait Visitor {
    /// Describes an entry from its own metadata, not a symlink target's.
    fn describe(&self, path: &Path, metadata: &Metadata) -> Result<FileInfo, Status>;
    fn io_status(&self, error: io::Error) -> Status;
    /// Asked for every entry, so that a walk matching nothing still stops.
    fn cancelled(&self) -> bool;
    /// Delivers an entry. An error ends the walk.
    fn deliver(&mut self, entry: FileInfo) -> Result<(), Status>;
}

impl Walk {
    pub fn new(request: &WalkRequest) -> Result<Self, Status> {
        if request.patterns.len() > MAX_PATTERNS || request.exclude_names.len() > MAX_EXCLUDED_NAMES
        {
            return Err(Status::invalid_argument(
                "too many walk patterns or excluded names",
            ));
        }
        for (field, value) in [
            ("depth", request.depth),
            ("max_results", request.max_results),
            ("max_scanned", request.max_scanned),
        ] {
            if value == Some(0) {
                return Err(Status::invalid_argument(format!(
                    "{field} must be greater than 0"
                )));
            }
        }
        if request
            .exclude_names
            .iter()
            .any(|name| name.is_empty() || name.contains(['/', '\0']))
        {
            return Err(Status::invalid_argument(
                "exclude_names takes entry names, not paths",
            ));
        }
        Ok(Self {
            patterns: compile(&request.patterns)?,
            excluded: request.exclude_names.iter().map(OsString::from).collect(),
            depth: request.depth,
            max_results: request.max_results.unwrap_or(MAX_RESULTS).min(MAX_RESULTS),
            max_scanned: request.max_scanned.unwrap_or(MAX_SCANNED).min(MAX_SCANNED),
        })
    }

    /// Walks `root`, depth first, and never descends into a symlink below it;
    /// `root` itself may be one, as in a listing. An entry that disappears
    /// during the walk is left out. Directories are opened by path, so one
    /// replaced by a symlink during the walk can be followed, with no more
    /// access than the calling thread already has.
    pub fn run(&self, root: &Path, visitor: &mut impl Visitor) -> Result<WalkSummary, Status> {
        let mut summary = WalkSummary::default();
        let mut results = 0;
        let mut result_bytes = 0;
        let mut pending = vec![(root.to_path_buf(), 1_u32)];
        'directories: while let Some((directory, depth)) = pending.pop() {
            let entries = match std::fs::read_dir(&directory) {
                Ok(entries) => entries,
                Err(error) if depth > 1 && is_gone(&error) => continue,
                Err(error) if depth > 1 && error.kind() == ErrorKind::PermissionDenied => {
                    summary.unreadable += 1;
                    continue;
                }
                Err(error) => return Err(visitor.io_status(error)),
            };
            for entry in entries {
                if visitor.cancelled() {
                    return Err(Status::unavailable("file walk cancelled"));
                }
                let entry = entry.map_err(|error| visitor.io_status(error))?;
                if summary.scanned == u64::from(self.max_scanned) {
                    summary.truncated = true;
                    break 'directories;
                }
                summary.scanned += 1;
                if self.excluded.contains(&entry.file_name()) {
                    continue;
                }
                let path = entry.path();
                let metadata = match std::fs::symlink_metadata(&path) {
                    Ok(metadata) => metadata,
                    Err(error) if is_gone(&error) => continue,
                    // The directory lists its entries but may not be entered.
                    Err(error) if error.kind() == ErrorKind::PermissionDenied => {
                        summary.unreadable += 1;
                        continue 'directories;
                    }
                    Err(error) => return Err(visitor.io_status(error)),
                };
                if metadata.is_dir() && self.depth.is_none_or(|max| depth < max) {
                    if pending.len() < MAX_PENDING_DIRECTORIES {
                        pending.push((path.clone(), depth + 1));
                    } else {
                        summary.truncated = true;
                    }
                }
                let relative = path.strip_prefix(root).unwrap_or(&path);
                if self
                    .patterns
                    .as_ref()
                    .is_some_and(|patterns| !patterns.is_match(relative))
                {
                    continue;
                }
                let info = visitor.describe(&path, &metadata)?;
                result_bytes += info.path.len()
                    + info.name.as_ref().map_or(0, String::len)
                    + info.symlink_target.as_ref().map_or(0, String::len);
                if results == self.max_results || result_bytes > MAX_RESULT_BYTES {
                    summary.truncated = true;
                    break 'directories;
                }
                results += 1;
                visitor.deliver(info)?;
            }
        }
        Ok(summary)
    }
}

fn is_gone(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

fn compile(patterns: &[String]) -> Result<Option<GlobSet>, Status> {
    if patterns.is_empty() {
        return Ok(None);
    }
    let invalid = |error| Status::invalid_argument(format!("invalid walk pattern: {error}"));
    let mut set = GlobSetBuilder::new();
    for pattern in pplx_space_spaced_guest_protocol::parse_globs(patterns.to_vec())? {
        set.add(
            GlobBuilder::new(pattern.as_str())
                .literal_separator(true)
                .build()
                .map_err(invalid)?,
        );
    }
    set.build().map(Some).map_err(invalid)
}

#[cfg(test)]
mod tests;
