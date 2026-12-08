//! This node's id: read from `SPACE_NODE_ID`, else from the node-id file, else
//! minted and written to that file through a temporary file and a rename, or
//! with a plain write when that fails and the file exists. Unix only.

use pplx_space_accounts::NodeId;
use pplx_space_atomic_file::{self as atomic_file, Durability, WriteOptions};

use std::fs::File;
use std::io::{self, ErrorKind, Write as _};
use std::path::{Path, PathBuf};

const SPACE_NODE_ID_ENV: &str = "SPACE_NODE_ID";

/// Why this node's identity could not be resolved or persisted.
#[derive(Debug, thiserror::Error)]
pub enum NodeIdError {
    #[error("failed to create node-id directory {path}")]
    CreateDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to write temporary node-id {path}")]
    WriteTemporary {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to replace node-id at {path}")]
    Replace {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "failed to write node-id at {path} after atomic write failed ({})",
        with_cause(atomic_error)
    )]
    WriteAfterAtomicFailure {
        path: PathBuf,
        atomic_error: Box<NodeIdError>,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to read node-id {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid node-id in {path}")]
    Invalid {
        path: PathBuf,
        #[source]
        source: uuid::Error,
    },
}

/// `error` followed by its direct cause, when it has one. An error shown
/// inside another's text, and not as its `#[source]`, needs this to keep
/// its cause.
fn with_cause(error: &NodeIdError) -> String {
    match std::error::Error::source(error) {
        Some(cause) => format!("{error}: {cause}"),
        None => error.to_string(),
    }
}

fn write_node_id_atomically(path: &Path, node_id: NodeId) -> Result<(), NodeIdError> {
    use atomic_file::AtomicWriteError as Failed;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|source| NodeIdError::CreateDirectory {
            path: parent.to_path_buf(),
            source,
        })?;
    }

    let temp_path = path.with_extension(format!("{}.tmp", std::process::id()));
    let write_temporary = |source| NodeIdError::WriteTemporary {
        path: temp_path.clone(),
        source,
    };
    let replace = |source| NodeIdError::Replace {
        path: path.to_path_buf(),
        source,
    };
    let directory = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let directory = File::open(directory).map_err(write_temporary)?;
    // `WriteOptions::fixed` needs same-name writes serialised. This call
    // relies on the name carrying the process id and on each service
    // resolving its node id once, at startup.
    atomic_file::write_at_with(
        &directory,
        path.file_name().unwrap_or_default(),
        WriteOptions::fixed(temp_path.file_name().unwrap_or_default()).mode(0o666),
        Durability::Ephemeral,
        |mut file| file.write_all(format!("{node_id}\n").as_bytes()),
    )
    .map(drop)
    .map_err(|failure| match failure {
        Failed::CreateTemporary(error) => write_temporary(error.into()),
        Failed::Write(error) | Failed::SyncFile(error) => write_temporary(error),
        refused @ (Failed::InvalidTemporaryName | Failed::InvalidName) => {
            write_temporary(io::Error::new(ErrorKind::InvalidInput, refused.to_string()))
        }
        Failed::Rename(error) => replace(error.into()),
        Failed::SyncDirectory(error) => replace(error),
    })
}

fn write_node_id(path: &Path, node_id: NodeId) -> Result<(), NodeIdError> {
    match write_node_id_atomically(path, node_id) {
        Ok(()) => Ok(()),
        Err(atomic_error) if path.exists() => {
            std::fs::write(path, format!("{node_id}\n")).map_err(|source| {
                NodeIdError::WriteAfterAtomicFailure {
                    path: path.to_path_buf(),
                    atomic_error: Box::new(atomic_error),
                    source,
                }
            })
        }
        Err(err) => Err(err),
    }
}

fn read_node_id(path: &Path) -> Result<Option<uuid::Uuid>, NodeIdError> {
    let content = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(NodeIdError::Read {
                path: path.to_path_buf(),
                source,
            });
        }
    };

    let content = content.trim();
    if content.is_empty() {
        return Ok(None);
    }

    uuid::Uuid::parse_str(content)
        .map(Some)
        .map_err(|source| NodeIdError::Invalid {
            path: path.to_path_buf(),
            source,
        })
}

fn resolve_node_id_with_env(
    path: &Path,
    env_node_id: Option<String>,
) -> Result<(String, String), NodeIdError> {
    if let Some(node_id) = env_node_id
        .map(|node_id| node_id.trim().to_string())
        .filter(|node_id| !node_id.is_empty())
    {
        return Ok((node_id, SPACE_NODE_ID_ENV.to_string()));
    }

    if let Some(node_id) = read_node_id(path)? {
        return Ok((node_id.to_string(), path.display().to_string()));
    }

    let node_id = NodeId::new();
    write_node_id(path, node_id)?;
    Ok((node_id.to_string(), path.display().to_string()))
}

/// Resolve this node's id and say where it came from.
///
/// The id is the trimmed `SPACE_NODE_ID` value when the variable holds valid
/// Unicode that is not blank; the file at `path` is then neither read nor
/// written. Otherwise it is the UUID in that file, or, when the file is
/// missing or blank, a new id written to `path`, creating its parent
/// directory if needed. A file that cannot be read, or whose content is
/// neither blank nor a UUID, is an error, and so is failing to write the new
/// id. The second element is the variable's name or `path` as displayed.
pub fn resolve_node_id(path: &Path) -> Result<(String, String), NodeIdError> {
    resolve_node_id_with_env(path, std::env::var(SPACE_NODE_ID_ENV).ok())
}

#[cfg(test)]
mod tests;
