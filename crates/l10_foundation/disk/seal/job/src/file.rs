use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::OpenOptions;
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;

use pplx_space_atomic_file::{WriteOptions, write_at_with};
use serde::{Deserialize, Serialize};

use crate::queue::{self, Entry, Job, Wait};
use crate::{JobDir, MAX_FILE_BYTES, MAX_LAYERS, VolumeId};

pub(crate) const FILE_NAME: &str = "seal-job";
pub(crate) const TEMPORARY_NAME: &str = ".seal-job.tmp";
const VERSION: u64 = 1;

/// Why a progress file could not be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Unreadable {
    /// What is at the file's name is a link, a FIFO, a socket or a device. A
    /// link is not followed and nothing is read. The next write replaces it.
    #[error("the file is not a regular file")]
    NotAFile,
    /// The file is larger than [`MAX_FILE_BYTES`].
    #[error("the file is too large")]
    TooLarge,
    /// The file is cut short, is not JSON, or does not hold what is expected.
    #[error("the file does not have the expected content")]
    Malformed,
    /// The file was written in a format this code does not know.
    #[error("unknown format version {found}")]
    UnknownVersion {
        /// The version the file names.
        found: u64,
    },
    /// The file belongs to another volume.
    #[error("the file belongs to volume {found}")]
    OtherVolume {
        /// The volume the file names.
        found: VolumeId,
    },
    /// The file holds more waiting names and removals than [`MAX_POINTS`] in
    /// count or [`MAX_POINT_BYTES`] in bytes.
    ///
    /// [`MAX_POINTS`]: crate::MAX_POINTS
    /// [`MAX_POINT_BYTES`]: crate::MAX_POINT_BYTES
    #[error("the file holds too many names and removals")]
    TooManyPoints,
    /// The file holds more than [`MAX_LAYERS`] layers.
    #[error("the file holds too many layers")]
    TooManyLayers,
    /// The file holds one layer twice.
    #[error("the file holds a layer twice")]
    DuplicateLayer,
}

pub(crate) enum Loaded {
    Job(Job),
    Unreadable(Unreadable),
    /// The file was written under a higher bind counter than the caller's.
    Newer {
        found: u64,
    },
}

#[derive(Deserialize)]
struct Header {
    version: u64,
    // Any values, so that a later format that keeps something else here still
    // reads as an unknown version.
    volume: Option<serde_json::Value>,
    bind_counter: Option<serde_json::Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    version: u64,
    volume: VolumeId,
    bind_counter: u64,
    queue: Vec<Entry>,
    wait: Wait,
}

/// A missing file, or one under a lower bind counter than the caller's, is an
/// empty job. A file under a higher one, whatever its format version, is told
/// apart, so that the caller does not write over it, unless the file names
/// another volume: its counter says nothing about this one. A failed read is an
/// error, so that a passing fault loses no progress.
pub(crate) fn load(dir: &JobDir, volume: VolumeId, bind_counter: u64) -> io::Result<Loaded> {
    let path = dir.path.join(FILE_NAME);
    // A link would let another file be read as the job, and a link to nowhere
    // would read as no file. Opening a FIFO without O_NONBLOCK waits for a
    // writer that may never come. What was opened is then looked at, so that
    // nothing can take its place in between. A directory is left to the read,
    // which fails.
    let opened = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path);
    let file = match opened {
        Ok(file) => {
            if is_special(&file.metadata()?) {
                return Ok(Loaded::Unreadable(Unreadable::NotAFile));
            }
            file
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(Loaded::Job(Job::default()));
        }
        Err(error) => return failed_open(error, std::fs::symlink_metadata(&path)),
    };
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(parse(&bytes, volume, bind_counter))
}

/// Neither a link nor a socket can be opened by `load`, so a look at the name
/// tells them apart. A regular file that could not be opened stays an error.
fn failed_open(error: io::Error, look: io::Result<std::fs::Metadata>) -> io::Result<Loaded> {
    match look {
        Ok(found) if is_special(&found) => Ok(Loaded::Unreadable(Unreadable::NotAFile)),
        _ => Err(error),
    }
}

/// A link, a FIFO, a socket or a device.
fn is_special(found: &std::fs::Metadata) -> bool {
    !found.is_file() && !found.is_dir()
}

fn parse(bytes: &[u8], volume: VolumeId, bind_counter: u64) -> Loaded {
    if bytes.len() > MAX_FILE_BYTES {
        return Loaded::Unreadable(Unreadable::TooLarge);
    }
    // The parser would also take a list of the values in field order.
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Loaded::Unreadable(Unreadable::Malformed);
    }
    // The version comes first: a later format need not have today's fields.
    let Ok(header) = serde_json::from_slice::<Header>(bytes) else {
        return Loaded::Unreadable(Unreadable::Malformed);
    };
    let other_volume = header
        .volume
        .as_ref()
        .and_then(|value| VolumeId::deserialize(value).ok())
        .is_some_and(|found| found != volume);
    let newer = header
        .bind_counter
        .as_ref()
        .and_then(serde_json::Value::as_u64);
    if let Some(found) = newer.filter(|&found| !other_volume && found > bind_counter) {
        return Loaded::Newer { found };
    }
    if header.version != VERSION {
        return Loaded::Unreadable(Unreadable::UnknownVersion {
            found: header.version,
        });
    }
    let Ok(stored) = serde_json::from_slice::<Stored>(bytes) else {
        return Loaded::Unreadable(Unreadable::Malformed);
    };
    if stored.volume != volume {
        return Loaded::Unreadable(Unreadable::OtherVolume {
            found: stored.volume,
        });
    }
    if stored.bind_counter < bind_counter {
        return Loaded::Job(Job::default());
    }
    let mut layers = HashSet::new();
    let mut layer_count = 0_usize;
    for entry in &stored.queue {
        if let Entry::Layer(layer) = entry {
            layer_count += 1;
            layers.insert(layer.id);
        }
    }
    if queue::over_limits(stored.queue.iter()) {
        return Loaded::Unreadable(Unreadable::TooManyPoints);
    }
    if layer_count > MAX_LAYERS {
        return Loaded::Unreadable(Unreadable::TooManyLayers);
    }
    // A layer held twice would make every later call report a wrong order.
    if layers.len() != layer_count {
        return Loaded::Unreadable(Unreadable::DuplicateLayer);
    }
    Loaded::Job(Job {
        queue: stored.queue,
        wait: stored.wait,
    })
}

pub(crate) fn store(dir: &JobDir, volume: VolumeId, bind_counter: u64, job: Job) -> io::Result<()> {
    let bytes = serde_json::to_vec(&Stored {
        version: VERSION,
        volume,
        bind_counter,
        queue: job.queue,
        wait: job.wait,
    })?;
    // What the limits allow always fits; this keeps a mistake from writing a
    // file the next call would throw away.
    if bytes.len() > MAX_FILE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::FileTooLarge,
            "the progress file would pass its size limit",
        ));
    }
    // One fixed temporary name, so that the next write removes what a crashed
    // one left. The caller's lock keeps two writes from running at once.
    write_at_with(
        &dir.directory,
        OsStr::new(FILE_NAME),
        WriteOptions::fixed(OsStr::new(TEMPORARY_NAME)),
        dir.durability,
        |mut file| file.write_all(&bytes),
    )
    .map_err(io::Error::other)?;
    Ok(())
}

#[cfg(test)]
mod tests;
