//! The walk of the volumes root: every record that is there.

use std::io;
use std::path::Path;

use pplx_space_disk_record::{Phase, Record, RecordDir, RecordError};
use uuid::Uuid;

use crate::supervisor::mark_found;

/// An entry of the volumes root that could not be read as a volume. It is
/// listed and never changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unreadable {
    /// The entry's name in the volumes root.
    pub name: String,
    /// What is wrong with it.
    pub why: String,
}

/// One volume as its record says it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeInfo {
    /// The volume.
    pub volume: Uuid,
    /// The one that the volume is served to.
    pub holder: String,
    /// The phase of the record.
    pub phase: Phase,
    /// How many sealed layers the record has.
    pub layers: usize,
    /// Whether a layer has no key, so that only this host has it.
    pub layer_without_key: bool,
}

/// The volumes of this boot, read from their records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeList {
    /// The volumes, in the order of their IDs.
    pub volumes: Vec<VolumeInfo>,
    /// How many directories hold a record of another boot.
    pub stale: usize,
    /// How many entries could not be read.
    pub unreadable: usize,
}

/// What the volumes root holds.
pub(crate) struct Scan {
    /// The records of this boot, in the order of their volumes' IDs.
    pub records: Vec<(Uuid, Record)>,
    /// The names of the directories with a record of another boot.
    pub stale: Vec<String>,
    /// The entries that could not be read.
    pub unreadable: Vec<Unreadable>,
    /// How many directories with a volume's name have no record.
    pub no_record: usize,
    /// The names of those that hold the mark of a failed flush, or in which
    /// that could not be looked up, each with what an operator is told.
    pub lone_marks: Vec<(String, &'static str)>,
}

impl Scan {
    pub(crate) fn list(self) -> VolumeList {
        let info = |(volume, record): (Uuid, Record)| VolumeInfo {
            volume,
            layers: record.layers.len(),
            layer_without_key: record.layers.iter().any(|layer| layer.key.is_none()),
            holder: record.holder,
            phase: record.phase,
        };
        VolumeList {
            // A deleted volume is no volume. Only its files may be left.
            volumes: {
                let records = self.records.into_iter();
                let live = records.filter(|(_, record)| !record.deleted);
                live.map(info).collect()
            },
            stale: self.stale.len(),
            unreadable: self.unreadable.len(),
        }
    }
}

/// Reads the record of `volume` in its directory under `root`. A directory
/// that is not there is `None`, like a directory with no record. A record
/// that names another volume is [`RecordError::OtherVolume`].
pub(crate) fn read_record(
    root: &Path,
    volume: Uuid,
    boot_id: &str,
) -> Result<Option<Record>, RecordError> {
    let name = volume.to_string();
    let dir = match RecordDir::open(&root.join(&name)) {
        Ok(dir) => dir,
        Err(RecordError::NoDirectory) => return Ok(None),
        Err(error) => return Err(error),
    };
    match dir.read(boot_id)? {
        Some(record) if record.volume_id != name => Err(RecordError::OtherVolume),
        record => Ok(record),
    }
}

/// Reads every entry of `root`. An entry with no record is not a volume
/// and is only counted; every other entry is in the result.
pub(crate) fn scan(root: &Path, boot_id: &str) -> io::Result<Scan> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(root)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    let mut scan = Scan {
        records: Vec::new(),
        stale: Vec::new(),
        unreadable: Vec::new(),
        no_record: 0,
        lone_marks: Vec::new(),
    };
    for name in names {
        // Only the form that the supervisor writes is a volume's name.
        let volume = Uuid::try_parse(&name)
            .ok()
            .filter(|id| id.to_string() == name);
        let why = match volume.map(|volume| (volume, read_record(root, volume, boot_id))) {
            None => "the name is not a volume ID".to_owned(),
            Some((volume, Ok(Some(record)))) => {
                scan.records.push((volume, record));
                continue;
            }
            Some((_, Ok(None))) => {
                scan.no_record += 1;
                let why = match mark_found(&root.join(&name)) {
                    Ok(false) | Err(RecordError::NoDirectory) => continue,
                    Ok(true) => {
                        "a mark of a failed flush and no record: \
                         look at the directory, then remove flush-failed in it"
                    }
                    Err(_) => "no record, and the mark of a failed flush could not be looked up",
                };
                scan.lone_marks.push((name, why));
                continue;
            }
            Some((_, Err(RecordError::OtherBoot))) => {
                scan.stale.push(name);
                continue;
            }
            Some((_, Err(error))) => error.to_string(),
        };
        scan.unreadable.push(Unreadable { name, why });
    }
    Ok(scan)
}
