//! Reads the OOM kill counters of a cgroup v2 `memory.events` file, with the
//! file's identity so a cgroup recreated at the same path is not mistaken for
//! a counter increment.

use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

/// The `oom_kill` and `oom_group_kill` counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub kills: u64,
    pub group_kills: u64,
}

impl Counts {
    /// The increase since `previous`. A counter below its previous value was
    /// reset, so its whole current value counts as the increase.
    fn delta(self, previous: Self) -> Self {
        Self {
            kills: self.kills.checked_sub(previous.kills).unwrap_or(self.kills),
            group_kills: self
                .group_kills
                .checked_sub(previous.group_kills)
                .unwrap_or(self.group_kills),
        }
    }

    /// Adds `other`, saturating at `u64::MAX`.
    pub fn add(&mut self, other: Self) {
        self.kills = self.kills.saturating_add(other.kills);
        self.group_kills = self.group_kills.saturating_add(other.group_kills);
    }
}

/// One reading of the OOM kill counters, with the identity (device and inode)
/// of the file it was read from.
#[derive(Clone, Copy, Debug)]
pub struct Sample {
    // The file identity changes when a cgroup is recreated at the same path.
    file_id: (u64, u64),
    pub counts: Counts,
}

impl Sample {
    /// The increase since `previous` when both samples read the same file; a
    /// counter below its previous value was reset, so its whole current value
    /// counts as the increase. Otherwise the file was recreated and all of
    /// this sample's counts are new.
    pub fn delta(self, previous: Self) -> Counts {
        if self.file_id == previous.file_id {
            self.counts.delta(previous.counts)
        } else {
            self.counts
        }
    }
}

/// Reads `memory.events` at `path`. `oom_kill` is required and
/// `oom_group_kill` reads as 0 when absent; either key with a missing or
/// malformed value is an `InvalidData` error, and when a key appears on
/// several lines the last one wins. An open, metadata or read error is
/// returned unchanged, so a missing file is `NotFound`.
pub fn read_events(path: &Path) -> io::Result<Sample> {
    let mut file = File::open(path)?;
    let metadata = file.metadata()?;
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid memory.events counter");
    let (mut kills, mut group_kills) = (None, None);
    for line in contents.lines() {
        let mut fields = line.split_whitespace();
        let target = match fields.next() {
            Some("oom_kill") => &mut kills,
            Some("oom_group_kill") => &mut group_kills,
            _ => continue,
        };
        *target = Some(
            fields
                .next()
                .and_then(|value| value.parse().ok())
                .ok_or_else(invalid)?,
        );
    }
    Ok(Sample {
        file_id: (metadata.dev(), metadata.ino()),
        counts: Counts {
            kills: kills.ok_or_else(invalid)?,
            group_kills: group_kills.unwrap_or(0),
        },
    })
}
