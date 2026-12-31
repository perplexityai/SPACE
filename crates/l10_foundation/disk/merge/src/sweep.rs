//! Removes the merged files that nothing names any more.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::Path;

use uuid::Uuid;

use crate::job::{self, merged_file_name, merged_temporary_name};
use crate::merge::Error;

#[cfg(test)]
mod tests;

#[cfg(test)]
type Hook = std::cell::RefCell<Option<Box<dyn FnOnce()>>>;

#[cfg(test)]
thread_local! {
    /// Runs once, between the listing and the read of the job file.
    static AFTER_LISTING: Hook = const { Hook::new(None) };
}

/// The caller's answer on whether a layer may still be named: by a list of
/// layers, an open job or a running merge.
///
/// After a [`discard`](crate::discard) that removed a job file, the job of the
/// volume is not known here: answer [`Named::NotKnown`] for its layers until
/// the control plane says that no offer is open. The same holds once a dropped
/// job whose layer was offered has ended.
///
/// Answer from the state at the time of the question, not from a copy made
/// before the sweep, and put a merged layer in the list before
/// [`adopted`](crate::VolumeMerge::adopted) is called: a job that ends between
/// the listing and the read of the job file holds nothing any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Named {
    Yes,
    No,
    NotKnown,
}

/// What a sweep did with the merged files that it found, by their names in the
/// directory. A file that is already gone at its removal is in none of
/// `removed`, `kept` and `failed`.
#[derive(Debug, Default)]
pub struct Swept {
    pub removed: Vec<String>,
    pub kept: Vec<String>,
    /// Files that were to go and could not be removed, each with the reason.
    pub failed: Vec<(String, io::Error)>,
}

/// Removes from a volume's `directory` the merged files, under their final and
/// temporary names, of every layer for which `named` answers [`Named::No`].
///
/// Answer `No` for a merged layer only when no list names it and the control
/// plane, asked at the time of the question, holds no row for it.
///
/// The sweep goes by the name of a file. So do not answer `No` for an id while
/// a listed layer of another id has its file under a name of that id.
///
/// An offer that a seal has not answered can still be taken: `named` must not
/// answer `No` for it.
///
/// The files of the merged layer and of the run of the volume's job are kept
/// without a question. Every file is kept, and nothing is asked, when the job
/// file cannot be read. Links, directories and other names are left alone. The
/// job file is not changed. A directory that is not there holds nothing.
pub fn sweep_merged_files(
    directory: &Path,
    mut named: impl FnMut(Uuid) -> Named,
) -> Result<Swept, Error> {
    // The order matters: list, then read the job, then ask, then remove. A job
    // planned after the listing gives its merged layer a fresh id, so the files
    // of that layer are not among the listed ones.
    let found = merged_files(directory)?;
    #[cfg(test)]
    if let Some(hook) = AFTER_LISTING.take() {
        hook();
    }
    // `None`: what the job of the volume holds is not known.
    let held: Option<BTreeSet<Uuid>> = job::read(directory).ok().map(|job| {
        job.into_iter()
            .flat_map(|job| job.run.clone().into_iter().chain([job.merged]))
            .collect()
    });
    let mut swept = Swept::default();
    for (id, names) in found {
        let goes = held.as_ref().is_some_and(|held| !held.contains(&id)) && named(id) == Named::No;
        for name in names {
            if !goes {
                swept.kept.push(name);
                continue;
            }
            match fs::remove_file(directory.join(&name)) {
                Ok(()) => swept.removed.push(name),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => swept.failed.push((name, error)),
            }
        }
    }
    Ok(swept)
}

/// Removes the temporary files that helpers left in a volume's directory, which
/// may be that of a moved volume: no list or job reads such a file. A helper
/// writes one only with the exclusive lock of the directory, so nothing is
/// removed while another holds it.
pub fn sweep_temporary_files(directory: &Path) -> Result<Swept, Error> {
    let failed = |source| Error::Io {
        what: "lock the volume directory",
        source,
    };
    let mut swept = Swept::default();
    let lock = match File::open(directory) {
        Ok(lock) => lock,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(swept),
        Err(source) => return Err(failed(source)),
    };
    // Held until the files are removed.
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(swept),
        Err(TryLockError::Error(source)) => return Err(failed(source)),
    }
    let names = merged_files(directory)?.into_values().flatten();
    for name in names.filter(|name| name.ends_with(".tmp")) {
        match fs::remove_file(directory.join(&name)) {
            Ok(()) => swept.removed.push(name),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => swept.failed.push((name, error)),
        }
    }
    // A process that another thread starts holds the descriptor until it execs.
    let _ = lock.unlock();
    Ok(swept)
}

/// The regular files that are named as a merged file or as its temporary file,
/// by the id of the layer.
fn merged_files(directory: &Path) -> Result<BTreeMap<Uuid, BTreeSet<String>>, Error> {
    let failed = |source| Error::Io {
        what: "list the volume directory",
        source,
    };
    let mut found: BTreeMap<Uuid, BTreeSet<String>> = BTreeMap::new();
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(found),
        Err(source) => return Err(failed(source)),
    };
    for entry in entries {
        let entry = entry.map_err(failed)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let Some(id) = layer_of(&name) else {
            continue;
        };
        // The type of the entry itself: a link is not followed.
        if entry.file_type().map_err(failed)?.is_file() {
            found.entry(id).or_default().insert(name);
        }
    }
    Ok(found)
}

/// The layer whose merged file or temporary file has this name.
fn layer_of(name: &str) -> Option<Uuid> {
    let rest = name.strip_prefix("merge-")?;
    let id = rest
        .strip_suffix(".layer.tmp")
        .or_else(|| rest.strip_suffix(".layer"))?;
    let id = Uuid::try_parse(id).ok()?;
    // Only the form that this crate writes: the parser takes others too.
    let file = merged_file_name(id);
    (name == file || name == merged_temporary_name(&file)).then_some(id)
}
