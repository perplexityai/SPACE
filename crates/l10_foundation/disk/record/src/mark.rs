//! A yes-or-no mark in a file that root makes ahead and that the server of a
//! volume only writes over, so it needs no right to make, rename or remove a
//! name in the folder.
//!
//! A mark is clear only when its file holds [`CLEAR`] and nothing else. An
//! empty, torn or strange entry reads as set: the marks guard lost writes, so
//! a write that a power cut ended half way must not read as clear.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _};
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

/// Both words have one length, so a change allocates nothing on a full disk.
const CLEAR: &[u8; 16] = b"pplx mark clear\n";
const SET: &[u8; 16] = b"pplx mark set  \n";
const NO_WAIT: i32 = nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK;

/// The content of a small plain file, or `None` for any other thing.
fn content(file: File) -> io::Result<Option<Vec<u8>>> {
    if !file.metadata()?.is_file() {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    file.take(SET.len() as u64 + 1).read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}

/// Whether the mark at `path` is set. With nothing of the name it is not.
/// Only a file of the length of a word is opened: every other entry is set by
/// being there, as a mark that nobody made ahead is.
pub fn mark_is_set(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(there) if !there.is_file() || there.len() != CLEAR.len() as u64 => return Ok(true),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(NO_WAIT)
        .open(path)?;
    Ok(content(file)?.is_none_or(|bytes| bytes != CLEAR))
}

fn store(file: &File, word: &[u8; 16]) -> io::Result<()> {
    file.write_all_at(word, 0)?;
    file.set_len(word.len() as u64)?;
    file.sync_data()
}

fn says_set(file: &File) -> io::Result<bool> {
    let there = file.metadata()?;
    if !there.is_file() || there.len() != SET.len() as u64 {
        return Ok(false);
    }
    let mut word = [0; SET.len()];
    file.read_exact_at(&mut word, 0)?;
    Ok(&word == SET)
}

fn sync_folder(path: &Path) -> io::Result<()> {
    let mut folder = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    if folder.as_os_str().is_empty() {
        folder = Path::new(".");
    }
    File::open(folder)?.sync_all()
}

/// Sets the mark at `path` and syncs it with its folder. `true`: it was set
/// already. One that says so in words is written again, and must take the write:
/// after a sync that failed, the next sync can pass with the word not on the
/// disk. A mark that was not made ahead is made here,
/// empty, which only a caller with the right to make names can do.
pub fn set_mark(path: &Path) -> io::Result<bool> {
    let before = match OpenOptions::new().write(true).create_new(true).open(path) {
        Ok(file) => {
            file.sync_all()?;
            false
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let set = mark_is_set(path)?;
            if set {
                // A link is the mark by being there: what it names is not
                // opened.
                if !fs::symlink_metadata(path)?.is_symlink() {
                    // A pipe must not wait for its writer, and only a file or
                    // a folder has content to sync.
                    let there = OpenOptions::new()
                        .read(true)
                        .custom_flags(NO_WAIT)
                        .open(path)?;
                    let kind = there.metadata()?.file_type();
                    if says_set(&there)? {
                        let file = OpenOptions::new()
                            .write(true)
                            .custom_flags(NO_WAIT)
                            .open(path)?;
                        store(&file, SET)?;
                    } else if kind.is_file() || kind.is_dir() {
                        there.sync_all()?;
                    }
                }
            } else {
                let file = OpenOptions::new()
                    .write(true)
                    .custom_flags(NO_WAIT)
                    .open(path)?;
                store(&file, SET)?;
            }
            set
        }
        Err(error) => return Err(error),
    };
    sync_folder(path)?;
    Ok(before)
}

/// Clears the mark at `path`, in place. It makes no file.
pub fn clear_mark(path: &Path) -> io::Result<()> {
    let file = OpenOptions::new()
        .write(true)
        .custom_flags(NO_WAIT)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    store(&file, CLEAR)
}

// The three below are for a server that was handed the open mark and can reach
// no folder: whoever made the mark has synced its name.

/// [`mark_is_set`] for a mark that is open already. It does not move the
/// file's position, which the one who opened it shares.
pub fn mark_is_set_in(file: &File) -> io::Result<bool> {
    let there = file.metadata()?;
    if !there.is_file() || there.len() != CLEAR.len() as u64 {
        return Ok(true);
    }
    let mut word = [0; CLEAR.len()];
    file.read_exact_at(&mut word, 0)?;
    Ok(&word != CLEAR)
}

/// [`set_mark`] for a mark that is open for writing.
pub fn set_mark_in(file: &File) -> io::Result<bool> {
    let set = mark_is_set_in(file)?;
    // A word that is there is written again: see [`set_mark`].
    if !set || says_set(file)? {
        store(file, SET)?;
    } else {
        file.sync_all()?;
    }
    Ok(set)
}

/// [`clear_mark`] for a mark that is open for writing.
pub fn clear_mark_in(file: &File) -> io::Result<()> {
    if !file.metadata()?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    store(file, CLEAR)
}

/// The name under which [`premake_mark`] fills a mark before it has its name.
pub(crate) fn pending_mark_name(name: &str) -> String {
    format!("{name}.pending")
}

/// Makes the mark at `path`, clear, for root to hand to the server. The name
/// gets the whole word or nothing. A mark that is there stays as it is: this
/// never clears one. The caller holds off other callers for the same path.
pub fn premake_mark(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => return sync_folder(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let name = path.file_name().and_then(|name| name.to_str());
    let name = name.ok_or(io::ErrorKind::InvalidInput)?;
    let pending = path.with_file_name(pending_mark_name(name));
    match fs::remove_file(&pending) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pending)?;
    store(&file, CLEAR)?;
    // A link, not a rename, which would take the place of a mark.
    match fs::hard_link(&pending, path) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
        _ => {}
    }
    fs::remove_file(&pending)?;
    sync_folder(path)
}

/// Removes the marks of `directory` and `write` that were made ahead and say
/// nothing, for root once the server is gone. A build that does not know the
/// words takes any mark that is there as set, so none that is clear may stay
/// behind a server.
pub fn remove_clear_marks(directory: &Path, write: uuid::Uuid) -> io::Result<()> {
    let [flush, open, written, blank] = server_mark_paths(directory, write);
    // A clear `blank` says that the write is not blank.
    for path in [flush, open, written, blank] {
        if !mark_is_set(&path)? {
            remove_there(&path)?;
        }
    }
    File::open(directory)?.sync_all()
}

fn remove_there(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// The paths of the marks that the server of a volume writes for `write`,
/// which root makes ahead with [`premake_mark`].
pub fn server_mark_paths(directory: &Path, write: uuid::Uuid) -> [PathBuf; 4] {
    [
        OsString::from(crate::FLUSH_FAILED_FILE),
        OsString::from(crate::SERVER_OPEN_FILE),
        OsString::from(crate::write_mark_name(write)),
        OsString::from(crate::blank_mark_name(write)),
    ]
    .map(|name| directory.join(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_open_mark_reads_and_changes_as_the_named_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mark");
        premake_mark(&path).unwrap();
        let open = OpenOptions::new().read(true).write(true).open(&path);
        let open = open.unwrap();
        assert!(!mark_is_set_in(&open).unwrap());
        assert!(!set_mark_in(&open).unwrap());
        assert!(mark_is_set(&path).unwrap());
        assert!(set_mark_in(&open).unwrap());
        clear_mark_in(&open).unwrap();
        assert!(!mark_is_set(&path).unwrap());
        assert!(!mark_is_set_in(&open).unwrap());
    }

    #[test]
    fn an_open_mark_of_another_length_is_set() {
        let dir = tempfile::tempdir().unwrap();
        for length in [0, CLEAR.len() as u64 - 1, CLEAR.len() as u64 + 1] {
            let file = File::create_new(dir.path().join(length.to_string())).unwrap();
            file.set_len(length).unwrap();
            assert!(mark_is_set_in(&file).unwrap(), "{length}");
        }
    }

    /// A write that a power cut ended half way must not read as clear.
    #[test]
    fn only_a_whole_word_reads_as_clear_or_blank() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mark");
        premake_mark(&path).unwrap();
        assert!(!mark_is_set(&path).unwrap());
        for cut in 0..SET.len() {
            for (new, old) in [(SET, CLEAR), (CLEAR, SET)] {
                let torn = [&new[..cut], &old[cut..]].concat();
                fs::write(&path, &torn).unwrap();
                assert_eq!(mark_is_set(&path).unwrap(), torn != CLEAR, "{torn:?}");
            }
        }
        fs::write(&path, b"").unwrap();
        assert!(mark_is_set(&path).unwrap());
    }

    /// What stays after a server must not read as lost to a build that takes
    /// a mark's being there as set.
    #[test]
    fn only_the_marks_that_say_nothing_are_removed_after_a_server() {
        let dir = tempfile::tempdir().unwrap();
        let paths = server_mark_paths(dir.path(), uuid::Uuid::nil());
        for path in &paths {
            premake_mark(path).unwrap();
        }
        set_mark(&paths[0]).unwrap();
        set_mark(&paths[3]).unwrap();
        remove_clear_marks(dir.path(), uuid::Uuid::nil()).unwrap();
        assert_eq!(paths.map(|path| path.exists()), [true, false, false, true]);
    }

    /// The server can set and clear a mark in a folder where it can make no
    /// name, and making one ahead never clears it.
    #[test]
    fn a_mark_changes_in_place_and_is_never_made_clear_again() {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
        if crate::run_mark::tests::ran_as_another_user() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mark");
        premake_mark(&path).unwrap();
        let made = fs::metadata(&path).unwrap().ino();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o500)).unwrap();
        let changed = set_mark(&path)
            .and_then(|_| clear_mark(&path))
            .and_then(|()| set_mark(&path));
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        assert!(!changed.unwrap());
        premake_mark(&path).unwrap();
        assert!(mark_is_set(&path).unwrap());
        assert_eq!(fs::metadata(&path).unwrap().ino(), made);
    }

    /// A bare file name has the empty path as its parent.
    #[test]
    fn the_folder_of_a_bare_name_is_the_current_one() {
        sync_folder(Path::new("mark")).unwrap();
    }

    /// An open of a pipe that waits for its other end would never return.
    #[test]
    fn a_pipe_at_a_mark_is_set_and_holds_nothing_up() {
        let dir = tempfile::tempdir().unwrap();
        let [_, _, _, blank] = server_mark_paths(dir.path(), uuid::Uuid::nil());
        nix::unistd::mkfifo(&blank, nix::sys::stat::Mode::S_IRWXU).unwrap();
        let (say, said) = std::sync::mpsc::channel();
        let (folder, pipe) = (dir.path().to_owned(), blank.clone());
        std::thread::spawn(move || {
            say.send(set_mark(&pipe).unwrap()).unwrap();
            remove_clear_marks(&folder, uuid::Uuid::nil()).unwrap();
            say.send(true).unwrap();
        });
        let limit = std::time::Duration::from_secs(1);
        assert_eq!(said.recv_timeout(limit), Ok(true), "the set waits");
        assert_eq!(said.recv_timeout(limit), Ok(true), "the removal waits");
        assert!(blank.exists(), "the pipe is removed");
    }

    #[test]
    fn a_link_at_a_mark_is_set_and_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("file"), b"kept").unwrap();
        for named in ["nothing", "file"] {
            let path = dir.path().join(format!("mark-{named}"));
            std::os::unix::fs::symlink(dir.path().join(named), &path).unwrap();
            assert!(set_mark(&path).unwrap());
        }
        assert_eq!(fs::read(dir.path().join("file")).unwrap(), b"kept");
        assert!(!dir.path().join("nothing").exists());
    }

    #[test]
    fn a_repeated_set_of_an_open_mark_writes_it_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mark");
        premake_mark(&path).unwrap();
        let open = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        assert!(!set_mark_in(&open).unwrap());
        assert!(set_mark_in(&open).unwrap());
        // A handle that takes no write cannot store the word again.
        set_mark_in(&File::open(&path).unwrap()).unwrap_err();
    }

    #[test]
    fn a_repeated_set_of_a_mark_that_takes_no_write_is_an_error() {
        use std::os::unix::fs::PermissionsExt as _;
        if crate::run_mark::tests::ran_as_another_user() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mark");
        premake_mark(&path).unwrap();
        assert!(!set_mark(&path).unwrap());
        assert!(set_mark(&path).unwrap());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
        set_mark(&path).unwrap_err();
        assert!(mark_is_set(&path).unwrap());
    }
}
