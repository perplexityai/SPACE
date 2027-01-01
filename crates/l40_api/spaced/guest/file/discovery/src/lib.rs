//! Resolves paths and walks directory trees for the guest agents, with the
//! same results on every platform. Every call blocks and runs with the
//! calling thread's credentials.

use std::fs::Metadata;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use pplx_space_spaced_guest_protocol::proto::operations::{
    FileInfo, FileType, WalkRequest, WalkSummary,
};
use tonic::Status;

use pplx_space_spaced_guest_protocol::filesystem_limits::{
    MAX_LIST_ENTRIES, MAX_LIST_METADATA_BYTES as MAX_RESULT_BYTES, MAX_WALK_SCANNED as MAX_SCANNED,
};

const MAX_RESULTS: u32 = MAX_LIST_ENTRIES as u32;
// Directories found and not read yet. Each holds its path in memory.
const MAX_PENDING_DIRECTORIES: usize = 16_384;
const MAX_GLOBS: usize = 256;

/// Resolves every symlink, `.` and `..` in `path` and reads the target's
/// own metadata, or `None` when a link took the target's place meanwhile.
/// An observation: the target can change before a later open.
pub fn canonicalize(path: &Path) -> io::Result<Option<(PathBuf, Metadata)>> {
    let path = std::fs::canonicalize(path)?;
    let metadata = std::fs::symlink_metadata(&path)?;
    Ok((!metadata.is_symlink()).then_some((path, metadata)))
}

/// A validated walk.
pub struct Walk {
    include: Option<GlobSet>,
    exclude: Option<GlobSet>,
    /// Kinds of entry to return, one bit for each `FileType`. Zero returns
    /// every kind.
    types: u32,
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
        if request.include_globs.len() + request.exclude_globs.len() > MAX_GLOBS {
            return Err(Status::invalid_argument("too many walk globs"));
        }
        let mut types = 0;
        for kind in &request.types {
            match FileType::try_from(*kind) {
                Ok(kind) if kind != FileType::Unspecified => types |= 1 << kind as u32,
                _ => return Err(Status::invalid_argument("types names an unknown file type")),
            }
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
        Ok(Self {
            include: compile(&request.include_globs)?,
            exclude: compile(&request.exclude_globs)?,
            types,
            depth: request.depth,
            max_results: request.max_results.unwrap_or(MAX_RESULTS).min(MAX_RESULTS),
            max_scanned: request.max_scanned.unwrap_or(MAX_SCANNED).min(MAX_SCANNED),
        })
    }

    pub fn run(&self, root: &Path, visitor: &mut impl Visitor) -> Result<WalkSummary, Status> {
        let mut summary = WalkSummary::default();
        let mut results = 0;
        let mut result_bytes = 0;
        let mut pending = vec![(root.to_owned(), 1)];
        'directories: while let Some((directory, depth)) = pending.pop() {
            if visitor.cancelled() {
                return Err(Status::unavailable("file walk cancelled"));
            }
            let entries = match children(&directory) {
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
                let path = entry.path();
                let metadata = match entry.metadata() {
                    Ok(metadata) => metadata,
                    Err(error) if is_gone(&error) => continue,
                    // The directory lists its entries but may not be entered.
                    Err(error) if error.kind() == ErrorKind::PermissionDenied => {
                        summary.unreadable += 1;
                        continue 'directories;
                    }
                    Err(error) => return Err(visitor.io_status(error)),
                };
                let relative = path.strip_prefix(root).unwrap_or(&path);
                // Before descent, so an excluded subtree costs no scan budget.
                if self
                    .exclude
                    .as_ref()
                    .is_some_and(|globs| globs.is_match(relative))
                {
                    continue;
                }
                let descend = metadata.is_dir()
                    && !is_link(&metadata)
                    && self.depth.is_none_or(|max| depth < max);
                if descend {
                    if pending.len() < MAX_PENDING_DIRECTORIES {
                        pending.push((path.clone(), depth + 1));
                    } else {
                        summary.truncated = true;
                    }
                }
                if self
                    .include
                    .as_ref()
                    .is_some_and(|globs| !globs.is_match(relative))
                {
                    continue;
                }
                // Before it is described, so an entry of another kind that
                // cannot be described does not end the walk.
                if self.types != 0 && self.types & (1 << kind(&metadata) as u32) == 0 {
                    continue;
                }
                if results == self.max_results {
                    summary.truncated = true;
                    break 'directories;
                }
                let info = visitor.describe(&path, &metadata)?;
                results += 1;
                result_bytes += info.path.len()
                    + info.name.as_ref().map_or(0, String::len)
                    + info.symlink_target.as_ref().map_or(0, String::len);
                if result_bytes > MAX_RESULT_BYTES {
                    summary.truncated = true;
                    break 'directories;
                }
                visitor.deliver(info)?;
            }
        }
        Ok(summary)
    }
}

/// Rechecks a queued directory before descent. This is an inventory, not a
/// confinement boundary: path components can change during a scan.
fn children(path: &Path) -> io::Result<std::fs::ReadDir> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_dir() || is_link(&metadata) {
        return Err(io::Error::from(ErrorKind::NotADirectory));
    }
    std::fs::read_dir(path)
}

fn is_link(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // Junctions are reparse points but need not be symbolic links.
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    metadata.is_symlink()
}

/// The kind every platform reports for an entry's own metadata.
fn kind(metadata: &Metadata) -> FileType {
    let kind = metadata.file_type();
    if kind.is_symlink() {
        FileType::Symlink
    } else if kind.is_dir() {
        FileType::Directory
    } else if kind.is_file() {
        FileType::File
    } else {
        FileType::Other
    }
}

fn is_gone(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

fn compile(patterns: &[String]) -> Result<Option<GlobSet>, Status> {
    if patterns.is_empty() {
        return Ok(None);
    }
    let invalid = |error| Status::invalid_argument(format!("invalid walk glob: {error}"));
    let mut set = GlobSetBuilder::new();
    for pattern in pplx_space_spaced_guest_protocol::parse_globs(patterns.to_vec())? {
        set.add(
            GlobBuilder::new(pattern.as_str())
                .literal_separator(true)
                .case_insensitive(cfg!(windows))
                .build()
                .map_err(invalid)?,
        );
    }
    set.build().map(Some).map_err(invalid)
}

#[cfg(test)]
mod tests;
