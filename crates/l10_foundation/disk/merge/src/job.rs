//! The one file of a volume's merge job.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::path::Path;

use pplx_space_atomic_file::{Durability, WriteOptions, write_at_with};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::merge::Error;

/// Name of the job's file in the volume's directory.
pub const JOB_FILE: &str = "merge-job.json";
pub(crate) const JOB_TEMPORARY_FILE: &str = "merge-job.json.tmp";
/// The version of the job file's format. Every change of the format raises it,
/// so that another build says that it does not know the version.
pub(crate) const VERSION: u64 = 4;

/// The name of a merged layer's file in the volume's directory.
pub fn merged_file_name(merged: Uuid) -> String {
    format!("merge-{merged}.layer")
}

/// The name under which the helper builds a merged file before it renames it
/// to `file`.
pub fn merged_temporary_name(file: &str) -> String {
    format!("{file}.tmp")
}

/// Where a job stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Planned,
    Built,
    Registered,
    Stored,
    Offered,
    /// The store refused the merged file for good.
    Held,
    Dropping,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Built {
    pub(crate) size: u64,
    pub(crate) digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "name", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum State {
    Planned,
    Built { built: Built },
    Registered { built: Built },
    Stored { built: Built, key: String },
    Offered { built: Built, key: String },
    Held { built: Built },
    Dropping,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Job {
    version: u64,
    pub(crate) volume: Uuid,
    /// Oldest first.
    pub(crate) run: Vec<Uuid>,
    pub(crate) merged: Uuid,
    pub(crate) state: State,
    /// Set before the register call goes out, so a row that may exist is
    /// cleared when the job is dropped.
    pub(crate) register_asked: bool,
    /// Tries of the step the job is at, written before each act starts.
    pub(crate) tries: u32,
    /// The list version of the register's answer. A job past its register has
    /// one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) list_version: Option<u64>,
    /// Set once the layer was offered to a seal, and never unset. A seal can
    /// have taken it, so the merged file is not removed with the job.
    pub(crate) offered: bool,
}

impl Job {
    pub(crate) fn planned(volume: Uuid, run: Vec<Uuid>, merged: Uuid) -> Self {
        Self {
            version: VERSION,
            volume,
            run,
            merged,
            state: State::Planned,
            register_asked: false,
            tries: 0,
            list_version: None,
            offered: false,
        }
    }

    pub(crate) fn stage(&self) -> Stage {
        match self.state {
            State::Planned => Stage::Planned,
            State::Built { .. } => Stage::Built,
            State::Registered { .. } => Stage::Registered,
            State::Stored { .. } => Stage::Stored,
            State::Offered { .. } => Stage::Offered,
            State::Held { .. } => Stage::Held,
            State::Dropping => Stage::Dropping,
        }
    }
}

/// Whether `digest` has the form of a SHA-256: 64 lower-case hex characters.
pub(crate) fn is_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn io_error(what: &'static str) -> impl FnOnce(io::Error) -> Error {
    move |source| Error::Io { what, source }
}

pub(crate) fn exists(directory: &Path) -> Result<bool, Error> {
    directory
        .join(JOB_FILE)
        .try_exists()
        .map_err(io_error("look for the job file"))
}

pub(crate) fn read(directory: &Path) -> Result<Option<Job>, Error> {
    let bytes = match fs::read(directory.join(JOB_FILE)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(io_error("read the job file")(source)),
    };
    let broken = |error: serde_json::Error| Error::BrokenJob {
        reason: error.to_string(),
    };
    // The version comes first: a later version may have other fields.
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(broken)?;
    let Some(version) = value.get("version").and_then(serde_json::Value::as_u64) else {
        return Err(Error::BrokenJob {
            reason: "no version".to_owned(),
        });
    };
    if version != VERSION {
        return Err(Error::UnknownVersion { version });
    }
    let job: Job = serde_json::from_value(value).map_err(broken)?;
    if job.run.len() < 2 || job.run.contains(&job.merged) {
        return Err(Error::BrokenJob {
            reason: "the run is not one".to_owned(),
        });
    }
    if matches!(job.state, State::Offered { .. }) && !job.offered {
        return Err(Error::BrokenJob {
            reason: "an offered job has no record of the offer".to_owned(),
        });
    }
    if let State::Built { built }
    | State::Registered { built }
    | State::Stored { built, .. }
    | State::Offered { built, .. }
    | State::Held { built } = &job.state
        && !is_digest(&built.digest)
    {
        return Err(Error::BrokenJob {
            reason: "the digest has another form".to_owned(),
        });
    }
    if matches!(
        job.state,
        State::Registered { .. }
            | State::Stored { .. }
            | State::Offered { .. }
            | State::Held { .. }
    ) && job.list_version.is_none()
    {
        return Err(Error::BrokenJob {
            reason: "no list version after the register".to_owned(),
        });
    }
    Ok(Some(job))
}

#[cfg(test)]
thread_local! {
    /// How many more writes of a job may be made on this thread, if a test
    /// set a limit. Every write after those fails.
    pub(crate) static WRITES_LEFT: std::cell::Cell<Option<u32>> =
        const { std::cell::Cell::new(None) };
}

pub(crate) fn write(directory: &Path, job: &Job) -> Result<(), Error> {
    #[cfg(test)]
    match WRITES_LEFT.get() {
        Some(0) => {
            return Err(io_error("write the job file")(io::Error::other(
                "the test lets no more writes through",
            )));
        }
        left => WRITES_LEFT.set(left.map(|left| left - 1)),
    }
    let bytes = serde_json::to_vec(job).map_err(|error| Error::Io {
        what: "encode the job",
        source: error.into(),
    })?;
    let parent = File::open(directory).map_err(io_error("open the volume directory"))?;
    // No sync: the directory does not outlive a boot, and neither may the job.
    write_at_with(
        &parent,
        OsStr::new(JOB_FILE),
        WriteOptions::fixed(OsStr::new(JOB_TEMPORARY_FILE)),
        Durability::Ephemeral,
        |mut file| file.write_all(&bytes),
    )
    .map(drop)
    .map_err(|error| Error::Io {
        what: "write the job file",
        source: io::Error::other(error),
    })
}

pub(crate) fn remove_if_there(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

pub(crate) fn remove(directory: &Path) -> Result<(), Error> {
    remove_if_there(&directory.join(JOB_TEMPORARY_FILE))
        .and_then(|()| remove_if_there(&directory.join(JOB_FILE)))
        .map_err(io_error("remove the job file"))
}

/// Removes the job file and no other file.
pub(crate) fn remove_job_file_only(directory: &Path) -> Result<(), Error> {
    remove_if_there(&directory.join(JOB_FILE)).map_err(io_error("remove the job file"))
}

/// Removes what a dropped job left of its merged layer. No list names the
/// temporary file. With `keep`, the file under the final name stays.
pub(crate) fn remove_merged(directory: &Path, merged: Uuid, keep: bool) -> Result<(), Error> {
    let file = merged_file_name(merged);
    remove_if_there(&directory.join(merged_temporary_name(&file)))
        .and_then(|()| {
            if keep {
                Ok(())
            } else {
                remove_if_there(&directory.join(file))
            }
        })
        .map_err(io_error("remove the merged file"))
}
