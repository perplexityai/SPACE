//! The mark of a device whose end has begun. Who ends a device writes it
//! before the first command to the kernel, which may not answer for a long
//! time. While it names a device of this boot, neither the device nor its
//! number is used again, and the volume is not served. Who sees the device gone
//! removes it. It lies in a directory of its own, so that its writer needs no
//! right to write in the volume's directory.

use std::fs::{File, Permissions};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use nix::errno::Errno;
use nix::fcntl::{OFlag, open, openat, renameat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};
use uuid::Uuid;

/// The directory of the mark in the volume's directory. Whoever makes the
/// volume makes it, writable for the writer of the mark.
pub const END_DIR: &str = "end";

/// The mark's name in [`END_DIR`].
pub const END_MARK_FILE: &str = "device-ending";

/// What the mark names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndMark {
    pub device_id: u32,
    pub owner_tag: u64,
    pub boot_id: String,
}

/// One publication of a mark. Each [`write_end_mark`] makes a new ID, also
/// for a mark that was written before, and only the file gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedEndMark {
    pub mark: EndMark,
    id: Uuid,
}

impl PublishedEndMark {
    pub fn id(&self) -> Uuid {
        self.id
    }
}

/// No mark is longer: two numbers, a boot ID and an ID.
const MARK_LIMIT: u64 = 256;

/// Where the mark of the volume of `directory` lies.
fn mark_directory(directory: &Path) -> PathBuf {
    directory.join(END_DIR)
}

/// The mark in the volume's `directory`, if there is one. A file that does not
/// read as a mark is an error, and its volume counts as marked. A mark of
/// format v1 is one, and the error says so.
pub fn read_end_mark(directory: &Path) -> io::Result<Option<PublishedEndMark>> {
    let end = match open_end_dir(directory) {
        Ok(end) => end,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    read_mark_in(&end)
}

/// [`read_end_mark`] in the open directory of the mark.
fn read_mark_in(end: &File) -> io::Result<Option<PublishedEndMark>> {
    let Some(text) = mark_text(end)? else {
        return Ok(None);
    };
    let words: Vec<&str> = text.split_whitespace().collect();
    let mark = match words[..] {
        ["v2", device_id, owner_tag, boot_id, id] => {
            let numbers = device_id.parse().ok().zip(owner_tag.parse().ok());
            let parsed = numbers.zip(Uuid::try_parse(id).ok());
            parsed.map(|((device_id, owner_tag), id)| PublishedEndMark {
                mark: EndMark {
                    device_id,
                    owner_tag,
                    boot_id: boot_id.to_owned(),
                },
                id,
            })
        }
        ["v1", ..] => return Err(invalid("the end mark is of format v1")),
        _ => None,
    };
    mark.map(Some)
        .ok_or_else(|| invalid("the end mark does not read"))
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}

/// The text of the mark, from a small plain file only. The writer of the mark
/// can put anything of that name there, and the reader must neither follow it
/// nor wait on it.
fn mark_text(end: &File) -> io::Result<Option<String>> {
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = match openat(end, END_MARK_FILE, flags, Mode::empty()) {
        Ok(file) => File::from(file),
        Err(Errno::ENOENT) => return Ok(None),
        Err(errno) => return Err(errno.into()),
    };
    if !file.metadata()?.is_file() {
        return Err(invalid("the end mark is not a plain file"));
    }
    let mut text = String::new();
    file.take(MARK_LIMIT + 1).read_to_string(&mut text)?;
    if text.len() as u64 > MARK_LIMIT {
        return Err(invalid("the end mark is too long"));
    }
    Ok(Some(text))
}

/// The directory of the mark, itself and not what a link there names.
pub fn open_end_dir(directory: &Path) -> io::Result<File> {
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let opened = open(&mark_directory(directory), flags, Mode::empty())?;
    Ok(File::from(opened))
}

/// Takes from a mark the rights beyond the ones it is written with. An earlier
/// program let the group write the file, so that another user of the group
/// could cut or extend it. A file with a second name is left as it is: the
/// mode is that of the file under every name.
pub fn narrow_end_mark(directory: &Path) -> io::Result<()> {
    let end = match open_end_dir(directory) {
        Ok(end) => end,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = match openat(&end, END_MARK_FILE, flags, Mode::empty()) {
        Ok(file) => File::from(file),
        Err(Errno::ENOENT) => return Ok(()),
        Err(errno) => return Err(errno.into()),
    };
    let found = file.metadata()?;
    let mode = found.permissions().mode() & 0o7777;
    if found.is_file() && found.nlink() == 1 && mode & !0o640 != 0 {
        file.set_permissions(Permissions::from_mode(mode & 0o640))?;
    }
    Ok(())
}

/// Puts the mark on the disk, whole, before it returns. It gives what it
/// published, read back from the file.
///
/// Calls for one directory may overlap. Each one publishes only the file that it
/// made and synced itself, under a name of its own, and the mark of the last
/// rename stays. A process that ends inside a call can leave that file behind;
/// nothing reads it.
///
/// A mark that [`read_end_mark`] would not read back is an error of the kind
/// `InvalidInput`, and no file is touched.
pub fn write_end_mark(directory: &Path, mark: &EndMark) -> io::Result<PublishedEndMark> {
    let EndMark {
        device_id,
        owner_tag,
        boot_id,
    } = mark;
    let id = Uuid::now_v7();
    let line = format!("v2 {device_id} {owner_tag} {boot_id} {}\n", id.simple());
    if boot_id.is_empty() || boot_id.contains(char::is_whitespace) || line.len() as u64 > MARK_LIMIT
    {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let end = open_end_dir(directory)?;
    let pending = format!("{END_MARK_FILE}.{}.pending", Uuid::now_v7().simple());
    let flags = OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW;
    let mode = Mode::from_bits_truncate(0o640);
    let mut file = File::from(openat(
        &end,
        pending.as_str(),
        flags | OFlag::O_CLOEXEC,
        mode,
    )?);
    let published = publish(&end, &pending, &mut file, &line);
    if published.is_err() {
        // This call's own file. Its error is the one to report.
        let _ = remove(&end, &pending);
    }
    published?;
    // Still locked, so no other writer has put its mark there since.
    match read_mark_in(&end)? {
        Some(there) if there.id == id && there.mark == *mark => Ok(there),
        _ => Err(io::Error::other("the end mark did not read back")),
    }
}

/// Fills the file `pending` and gives it the mark's name.
fn publish(end: &File, pending: &str, file: &mut File, line: &str) -> io::Result<()> {
    // The group of the directory may read the mark and not write it, whatever
    // the umask of the writer is.
    file.set_permissions(Permissions::from_mode(0o640))?;
    file.write_all(line.as_bytes())?;
    file.sync_all()?;
    // Held to the close of the directory, so that no clear removes this mark on
    // the strength of the one that was there before.
    end.lock()?;
    renameat(end, pending, end, END_MARK_FILE)?;
    end.sync_all()
}

/// Removes the publication `seen`, for a caller that has seen the device it
/// names gone. `Ok(false)`: the mark there is another one, or the same mark
/// published again, and stays. A mark that does
/// not read is an error and stays too.
pub fn clear_end_mark(directory: &Path, seen: &PublishedEndMark) -> io::Result<bool> {
    let end = match open_end_dir(directory) {
        Ok(end) => end,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(error),
    };
    end.lock()?;
    match read_mark_in(&end)? {
        Some(there) if there != *seen => return Ok(false),
        _ => {}
    }
    remove(&end, END_MARK_FILE)?;
    // Also with no mark left: the removal that took it may not be on the disk.
    end.sync_all()?;
    Ok(true)
}

/// `false` when there was nothing of the name.
fn remove(end: &File, name: &str) -> io::Result<bool> {
    match unlinkat(end, name, UnlinkatFlags::NoRemoveDir) {
        Ok(()) => Ok(true),
        Err(Errno::ENOENT) => Ok(false),
        Err(errno) => Err(errno.into()),
    }
}
