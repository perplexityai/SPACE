//! Where the claim file of a write file is, and the record of it in the lock
//! file of the server. Not from upstream.
//!
//! The claim file is in a folder that the caller names, in memory, so that a
//! stop and a delete need no free space on the disk of the write file. Two
//! calls that name different folders would each get a claim. So the server
//! writes the place of its claim file into its lock file, which lies beside the
//! write file, and an end call compares.
//!
//! The record is one line, added at the end of the lock file while its `flock`
//! is held, and it counts for one boot. The last whole line stands: one that is
//! cut, by a full disk or a kill, leaves the one before it.

use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::claim::{ClaimFile, boot_id};
use crate::server_lock::{check_same_file, try_lock};

/// The first and the last word of a record.
const FORMAT: &str = "ublk-claim-1";
const END: &str = "end";

/// More than two of the longest records: a path of `PATH_MAX` bytes in hex.
const TAIL: u64 = 32 << 10;

/// The place of the claim file of one write file.
#[derive(Debug, Clone)]
pub(crate) struct ClaimPlace {
    /// The claim file, in the canonical path of its folder.
    path: PathBuf,
    /// The device and the inode of the folder.
    folder: (u64, u64),
}

fn id(path: &Path) -> io::Result<(u64, u64)> {
    let folder = std::fs::metadata(path)?;
    Ok((folder.dev(), folder.ino()))
}

impl ClaimPlace {
    /// The place for the write file at the canonical path `write_file` in
    /// `claim_dir`, which must be a folder of the effective user that no other
    /// can write. It makes nothing.
    ///
    /// The name is the SHA-256 of the path: a path can be longer than a name
    /// may be, and one that is cut or has its slashes replaced can be that of
    /// another write file too.
    pub(crate) fn of(write_file: &Path, claim_dir: &Path) -> io::Result<Self> {
        let folder = claim_dir.canonicalize()?;
        let status = std::fs::metadata(&folder)?;
        if !status.is_dir() {
            return Err(io::Error::from_raw_os_error(libc::ENOTDIR));
        }
        let user = nix::unistd::geteuid().as_raw();
        if status.uid() != user || status.mode() & 0o022 != 0 {
            return Err(io::Error::from_raw_os_error(libc::EPERM));
        }
        let name = hex(&Sha256::digest(write_file.as_os_str().as_bytes()));
        Ok(Self {
            path: folder.join(name + ".delete-claim"),
            folder: (status.dev(), status.ino()),
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn is_same(&self, other: &Self) -> bool {
        self.folder == other.folder && self.path.file_name() == other.path.file_name()
    }

    /// The place that the last server of this boot wrote into `lock_file`.
    pub(crate) fn recorded_in(lock_file: &File) -> io::Result<Option<Self>> {
        let from = lock_file.metadata()?.len().saturating_sub(TAIL);
        let mut bytes = vec![0; TAIL as usize];
        let mut read = 0;
        while let Some(rest) = bytes.get_mut(read..).filter(|rest| !rest.is_empty()) {
            match lock_file.read_at(rest, from + read as u64) {
                Ok(0) => break,
                Ok(more) => read += more,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        bytes.truncate(read);
        let last = bytes.rsplit(|byte| *byte == b'\n').find_map(parse);
        let boot = boot_id()?;
        Ok(last
            .filter(|(of_boot, _)| of_boot.as_bytes() == boot)
            .map(|(_, place)| place))
    }

    /// Adds this place to `lock_file`, whose `flock` the caller holds. When it
    /// fails, the record before it stands.
    pub(crate) fn record_in(&self, lock_file: &File) -> io::Result<()> {
        let boot = boot_id()?;
        let boot = str::from_utf8(&boot).map_err(|_| io::ErrorKind::InvalidData)?;
        let (dev, ino) = self.folder;
        let path = hex(self.path.as_os_str().as_bytes());
        // The first newline ends what a cut record left.
        let line = format!("\n{FORMAT} {boot} {dev} {ino} {path} {END}\n");
        let len = lock_file.metadata()?.len();
        let written = lock_file.write_all_at(line.as_bytes(), len);
        if written.is_err()
            && let Err(error) = lock_file.set_len(len)
        {
            tracing::warn!(%error, "a cut record stays in the lock file");
        }
        written
    }

    /// The claim of this place, taken, if nothing in this boot still needs it.
    /// `None` when a call holds it, when it has a note of a delete, and when
    /// the file or its folder is not the one that was there.
    pub(crate) fn take_unused(&self) -> io::Result<Option<ClaimFile>> {
        let not_there = |error: &io::Error| {
            matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            )
        };
        let folder = self.path.parent().map(id).transpose();
        match folder {
            Ok(folder) if folder == Some(self.folder) => {}
            Ok(_) => return Ok(None),
            Err(error) if not_there(&error) => return Ok(None),
            Err(error) => return Err(error),
        }
        let claim = match ClaimFile::open_there(&self.path) {
            Ok(claim) => claim,
            Err(error) if not_there(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        match try_lock(claim.file()) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(None),
            Err(error) => return Err(error),
        }
        let unused = check_same_file(claim.file(), &self.path).is_ok() && !claim.has_notes()?;
        Ok(unused.then_some(claim))
    }
}

/// The boot and the place of a whole record.
fn parse(line: &[u8]) -> Option<(&str, ClaimPlace)> {
    let line = str::from_utf8(line).ok()?;
    let words: Vec<&str> = line.split(' ').collect();
    match words[..] {
        [FORMAT, boot, dev, ino, path, END] => {
            let folder = (dev.parse().ok()?, ino.parse().ok()?);
            let path = path_of(path)?;
            Some((boot, ClaimPlace { path, folder }))
        }
        _ => None,
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The path whose bytes [`hex`] made `hex` of.
pub(crate) fn path_of(hex: &str) -> Option<PathBuf> {
    let (pairs, rest) = hex.as_bytes().as_chunks::<2>();
    let digit = |byte: u8| char::from(byte).to_digit(16);
    let bytes: Option<Vec<u8>> = pairs
        .iter()
        .map(|[high, low]| u8::try_from(digit(*high)? << 4 | digit(*low)?).ok())
        .collect();
    rest.is_empty()
        .then_some(bytes?)
        .map(|bytes| OsString::from_vec(bytes).into())
}

/// The claim file of a test whose `claim_dir` is the folder of its write file.
#[cfg(test)]
pub(crate) fn claim_path(write_file: &Path) -> PathBuf {
    let place = ClaimPlace::of(write_file, write_file.parent().unwrap());
    place.unwrap().path
}
