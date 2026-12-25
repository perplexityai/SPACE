use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read as _, Write as _};

use pplx_space_atomic_file::{WriteOptions, write_at_with};
use serde::{Deserialize, Serialize};

use crate::queue::{Entry, Job, Wait};
use crate::{JobDir, MAX_FILE_BYTES, MAX_LAYERS, MAX_POINTS, VolumeId};

pub(crate) const FILE_NAME: &str = "seal-job";
pub(crate) const TEMPORARY_NAME: &str = ".seal-job.tmp";
const VERSION: u64 = 1;

/// Why a progress file could not be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Unreadable {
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
    /// The file holds more than [`MAX_POINTS`] waiting names and removals.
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
}

#[derive(Deserialize)]
struct Header {
    version: u64,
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

/// A missing file, or one from another attachment of the volume, is an empty
/// job. A failed read is an error, so that a passing fault loses no progress.
pub(crate) fn load(dir: &JobDir, volume: VolumeId, bind_counter: u64) -> io::Result<Loaded> {
    let file = match File::open(dir.path.join(FILE_NAME)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(Loaded::Job(Job::default()));
        }
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(parse(&bytes, volume, bind_counter))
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
    if stored.bind_counter != bind_counter {
        return Loaded::Job(Job::default());
    }
    let mut layers = HashSet::new();
    let mut layer_count = 0_usize;
    let mut point_count = 0_usize;
    for entry in &stored.queue {
        match entry {
            Entry::Layer(layer) => {
                layer_count += 1;
                layers.insert(layer.id);
            }
            Entry::Point(_) | Entry::Drop(_) => point_count += 1,
        }
    }
    if point_count > MAX_POINTS {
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
