//! SFTP v3 worker for the embedded SSH server.
//!
//! The daemon re-executes itself in this mode, already running as the
//! authenticated user, so the kernel checks every path against that user's
//! permissions. It speaks SFTP on stdin and stdout, and ends with them.
//! Relative paths resolve against the user's home directory.

use std::collections::HashMap;
use std::io::SeekFrom;
use std::os::fd::AsFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};

use nix::sys::stat::{UtimensatFlags, futimens, utimensat};
use nix::sys::time::TimeSpec;
use nix::unistd::{Gid, Uid};
use russh_sftp::protocol::{
    Attrs, Data, File, FileAttributes, Handle, Name, OpenFlags, Packet, Status, StatusCode, Version,
};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use tokio::fs::{self, OpenOptions};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio_util::sync::{CancellationToken, DropGuard};

const MAX_READ_LEN: usize = 256 * 1024;
const MAX_OPEN_HANDLES: usize = 256;
/// OpenSSH's rename that replaces the destination.
const POSIX_RENAME: &str = "posix-rename@openssh.com";
/// Keeps a directory reply under the 256 KiB packets clients accept.
const MAX_DIR_ENTRIES_PER_REPLY: usize = 128;

#[cfg(feature = "service-entrypoint")]
pub(crate) fn sftp_worker_requested() -> bool {
    std::env::var_os(super::ssh::SFTP_WORKER_MODE_ENV).is_some()
}

/// Serve SFTP on stdin and stdout until stdin closes.
#[cfg(feature = "service-entrypoint")]
pub(crate) fn run_sftp_worker() -> std::io::Result<()> {
    let home_dir = std::env::var_os("HOME").map_or_else(|| PathBuf::from("/"), PathBuf::from);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(serve(
        tokio::io::join(tokio::io::stdin(), tokio::io::stdout()),
        SftpSessionHandler::new(home_dir),
    ));
    // A blocked stdin read must not keep the process alive.
    runtime.shutdown_background();
    Ok(())
}

/// `russh_sftp` serves on a detached task that owns the stream, so the
/// stream's drop is what marks the end of the session.
async fn serve<S>(stream: S, handler: SftpSessionHandler)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ended = CancellationToken::new();
    russh_sftp::server::run(
        SessionStream {
            stream,
            failed: false,
            _ended: ended.clone().drop_guard(),
        },
        handler,
    )
    .await;
    ended.cancelled().await;
}

/// Ends the session on a failed write: `russh_sftp` only stops at end of
/// input, and would otherwise keep serving a client that cannot hear it.
struct SessionStream<S> {
    stream: S,
    failed: bool,
    _ended: DropGuard,
}

impl<S: AsyncRead + Unpin> AsyncRead for SessionStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.failed {
            return Poll::Ready(Ok(()));
        }
        match Pin::new(&mut self.stream).poll_read(cx, buf) {
            Poll::Ready(Err(_)) => {
                self.failed = true;
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for SessionStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.failed |= matches!(result, Poll::Ready(Err(_)));
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        self.failed |= matches!(result, Poll::Ready(Err(_)));
        result
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Apply the attributes a client sent, in the order OpenSSH does: a size
/// change would reset the times, and a new owner may lose the right to the rest.
fn apply_attrs(
    attrs: &FileAttributes,
    set_len: impl FnOnce(u64) -> std::io::Result<()>,
    set_mode: impl FnOnce(std::fs::Permissions) -> std::io::Result<()>,
    set_times: impl FnOnce(&TimeSpec, &TimeSpec) -> nix::Result<()>,
    set_owner: impl FnOnce(Option<Uid>, Option<Gid>) -> nix::Result<()>,
) -> std::io::Result<()> {
    if let Some(size) = attrs.size {
        set_len(size)?;
    }
    if let Some(mode) = attrs.permissions {
        set_mode(std::fs::Permissions::from_mode(mode & 0o7777))?;
    }
    if attrs.atime.is_some() || attrs.mtime.is_some() {
        let time = |seconds: Option<u32>| {
            seconds.map_or(TimeSpec::UTIME_OMIT, |seconds| {
                TimeSpec::new(seconds.into(), 0)
            })
        };
        set_times(&time(attrs.atime), &time(attrs.mtime))?;
    }
    if attrs.uid.is_some() || attrs.gid.is_some() {
        set_owner(attrs.uid.map(Uid::from_raw), attrs.gid.map(Gid::from_raw))?;
    }
    Ok(())
}

/// Split one length-prefixed SSH string off `data`.
fn take_string(data: &[u8]) -> Option<(&str, &[u8])> {
    let (len, rest) = data.split_first_chunk::<4>()?;
    let (text, rest) = rest.split_at_checked(usize::try_from(u32::from_be_bytes(*len)).ok()?)?;
    Some((std::str::from_utf8(text).ok()?, rest))
}

fn ok_status(id: u32) -> Status {
    Status {
        id,
        status_code: StatusCode::Ok,
        error_message: String::new(),
        language_tag: "en".to_string(),
    }
}

enum OpenHandle {
    File(tokio::fs::File),
    Dir(std::vec::IntoIter<File>),
}

pub(super) struct SftpSessionHandler {
    home_dir: PathBuf,
    next_handle_id: u64,
    handles: HashMap<String, OpenHandle>,
}

impl SftpSessionHandler {
    pub(super) fn new(home_dir: PathBuf) -> Self {
        Self {
            home_dir,
            next_handle_id: 1,
            handles: HashMap::new(),
        }
    }

    fn resolve_path(&self, raw: &str) -> PathBuf {
        if raw.is_empty() || raw == "." {
            return self.home_dir.clone();
        }
        let path = Path::new(raw);
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            self.home_dir.join(path)
        }
    }

    /// Checked before opening, so a refused open has no effect on the file.
    fn require_free_handle(&self) -> Result<(), StatusCode> {
        if self.handles.len() >= MAX_OPEN_HANDLES {
            return Err(StatusCode::Failure);
        }
        Ok(())
    }

    fn alloc_handle(&mut self, handle: OpenHandle) -> String {
        let id = self.next_handle_id;
        self.next_handle_id = self.next_handle_id.wrapping_add(1);
        let key = format!("h-{id}");
        self.handles.insert(key.clone(), handle);
        key
    }

    async fn rename_path(
        &self,
        old: &str,
        new: &str,
        flags: RenameFlags,
    ) -> Result<(), StatusCode> {
        let (old, new) = (self.resolve_path(old), self.resolve_path(new));
        tokio::task::spawn_blocking(move || renameat_with(CWD, old, CWD, new, flags))
            .await
            .map_err(|_| StatusCode::Failure)?
            .map_err(|err| Self::map_io_error(&err.into()))
    }

    fn map_io_error(err: &std::io::Error) -> StatusCode {
        match err.kind() {
            std::io::ErrorKind::NotFound => StatusCode::NoSuchFile,
            std::io::ErrorKind::PermissionDenied => StatusCode::PermissionDenied,
            _ => StatusCode::Failure,
        }
    }

    fn metadata_to_attrs(meta: &std::fs::Metadata) -> FileAttributes {
        FileAttributes {
            size: Some(meta.len()),
            uid: Some(meta.uid()),
            user: None,
            gid: Some(meta.gid()),
            group: None,
            permissions: Some(meta.mode()),
            atime: u32::try_from(meta.atime()).ok(),
            mtime: u32::try_from(meta.mtime()).ok(),
        }
    }
}

impl russh_sftp::server::Handler for SftpSessionHandler {
    type Error = StatusCode;

    fn unimplemented(&self) -> Self::Error {
        StatusCode::OpUnsupported
    }

    async fn init(
        &mut self,
        version: u32,
        _extensions: HashMap<String, String>,
    ) -> Result<Version, Self::Error> {
        Ok(Version {
            version: version.min(3),
            extensions: HashMap::from([(POSIX_RENAME.to_owned(), "1".to_owned())]),
        })
    }

    async fn realpath(&mut self, id: u32, path: String) -> Result<Name, Self::Error> {
        let resolved = self.resolve_path(&path);
        let canonical = fs::canonicalize(&resolved).await.unwrap_or(resolved);
        let name = canonical.to_string_lossy().into_owned();
        Ok(Name {
            id,
            files: vec![File::dummy(name)],
        })
    }

    async fn stat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
        let resolved = self.resolve_path(&path);
        let meta = fs::metadata(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(Attrs {
            id,
            attrs: Self::metadata_to_attrs(&meta),
        })
    }

    async fn lstat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
        let resolved = self.resolve_path(&path);
        let meta = fs::symlink_metadata(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(Attrs {
            id,
            attrs: Self::metadata_to_attrs(&meta),
        })
    }

    async fn fstat(&mut self, id: u32, handle: String) -> Result<Attrs, Self::Error> {
        let Some(OpenHandle::File(file)) = self.handles.get(&handle) else {
            return Err(StatusCode::BadMessage);
        };
        let meta = file
            .metadata()
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(Attrs {
            id,
            attrs: Self::metadata_to_attrs(&meta),
        })
    }

    async fn open(
        &mut self,
        id: u32,
        filename: String,
        pflags: OpenFlags,
        attrs: FileAttributes,
    ) -> Result<Handle, Self::Error> {
        self.require_free_handle()?;
        let resolved = self.resolve_path(&filename);
        let mut opts = OpenOptions::new();
        opts.read(pflags.contains(OpenFlags::READ));
        opts.write(pflags.contains(OpenFlags::WRITE));
        opts.append(pflags.contains(OpenFlags::APPEND));
        opts.create(pflags.contains(OpenFlags::CREATE));
        opts.truncate(pflags.contains(OpenFlags::TRUNCATE));
        opts.create_new(pflags.contains(OpenFlags::EXCLUDE));
        // The mode is for a file this call creates; an existing one keeps its own.
        if let Some(mode) = attrs.permissions {
            opts.mode(mode & 0o7777);
        }
        let file = opts
            .open(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        let handle = self.alloc_handle(OpenHandle::File(file));
        Ok(Handle { id, handle })
    }

    async fn close(&mut self, id: u32, handle: String) -> Result<Status, Self::Error> {
        self.handles.remove(&handle);
        Ok(ok_status(id))
    }

    async fn read(
        &mut self,
        id: u32,
        handle: String,
        offset: u64,
        len: u32,
    ) -> Result<Data, Self::Error> {
        let Some(OpenHandle::File(file)) = self.handles.get_mut(&handle) else {
            return Err(StatusCode::BadMessage);
        };
        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        let read_len = usize::try_from(len)
            .unwrap_or(MAX_READ_LEN)
            .min(MAX_READ_LEN);
        let mut buf = vec![0u8; read_len];
        let n = file
            .read(&mut buf)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        if n == 0 {
            return Err(StatusCode::Eof);
        }
        buf.truncate(n);
        Ok(Data { id, data: buf })
    }

    async fn write(
        &mut self,
        id: u32,
        handle: String,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<Status, Self::Error> {
        let Some(OpenHandle::File(file)) = self.handles.get_mut(&handle) else {
            return Err(StatusCode::BadMessage);
        };
        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        file.write_all(&data)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        // `tokio::fs` reports a failed write on the next operation; report it
        // on this one, before the client is told the data was accepted.
        file.flush().await.map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }

    async fn opendir(&mut self, id: u32, path: String) -> Result<Handle, Self::Error> {
        self.require_free_handle()?;
        let resolved = self.resolve_path(&path);
        let mut rd = fs::read_dir(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        let mut entries = Vec::new();
        while let Some(entry) = rd
            .next_entry()
            .await
            .map_err(|err| Self::map_io_error(&err))?
        {
            let name = entry.file_name().to_string_lossy().into_owned();
            let attrs = match entry.metadata().await {
                Ok(meta) => Self::metadata_to_attrs(&meta),
                Err(_) => FileAttributes::default(),
            };
            entries.push(File::new(name, attrs));
        }
        let handle = self.alloc_handle(OpenHandle::Dir(entries.into_iter()));
        Ok(Handle { id, handle })
    }

    async fn readdir(&mut self, id: u32, handle: String) -> Result<Name, Self::Error> {
        let Some(OpenHandle::Dir(entries)) = self.handles.get_mut(&handle) else {
            return Err(StatusCode::BadMessage);
        };
        let files: Vec<File> = entries.by_ref().take(MAX_DIR_ENTRIES_PER_REPLY).collect();
        if files.is_empty() {
            return Err(StatusCode::Eof);
        }
        Ok(Name { id, files })
    }

    async fn remove(&mut self, id: u32, filename: String) -> Result<Status, Self::Error> {
        let resolved = self.resolve_path(&filename);
        fs::remove_file(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }

    async fn mkdir(
        &mut self,
        id: u32,
        path: String,
        attrs: FileAttributes,
    ) -> Result<Status, Self::Error> {
        let resolved = self.resolve_path(&path);
        let mut builder = fs::DirBuilder::new();
        if let Some(mode) = attrs.permissions {
            builder.mode(mode & 0o7777);
        }
        builder
            .create(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }

    async fn rmdir(&mut self, id: u32, path: String) -> Result<Status, Self::Error> {
        let resolved = self.resolve_path(&path);
        fs::remove_dir(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }

    async fn rename(
        &mut self,
        id: u32,
        oldpath: String,
        newpath: String,
    ) -> Result<Status, Self::Error> {
        // SFTP version 3 refuses an existing destination. Clients that want to
        // replace it use the extension below.
        self.rename_path(&oldpath, &newpath, RenameFlags::NOREPLACE)
            .await?;
        Ok(ok_status(id))
    }

    async fn extended(
        &mut self,
        id: u32,
        request: String,
        data: Vec<u8>,
    ) -> Result<Packet, Self::Error> {
        if request != POSIX_RENAME {
            return Err(StatusCode::OpUnsupported);
        }
        let (oldpath, rest) = take_string(&data).ok_or(StatusCode::BadMessage)?;
        let (newpath, _) = take_string(rest).ok_or(StatusCode::BadMessage)?;
        self.rename_path(oldpath, newpath, RenameFlags::empty())
            .await?;
        Ok(Packet::Status(ok_status(id)))
    }

    async fn readlink(&mut self, id: u32, path: String) -> Result<Name, Self::Error> {
        let resolved = self.resolve_path(&path);
        let target = fs::read_link(&resolved)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(Name {
            id,
            files: vec![File::dummy(target.to_string_lossy().into_owned())],
        })
    }

    async fn symlink(
        &mut self,
        id: u32,
        first: String,
        second: String,
    ) -> Result<Status, Self::Error> {
        // OpenSSH sends the target first, against the SFTP draft, and other
        // clients follow it. The target is stored as sent: a relative one is
        // relative to the link, not to the home directory.
        let (target, link) = (first, self.resolve_path(&second));
        fs::symlink(&target, &link)
            .await
            .map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }

    async fn setstat(
        &mut self,
        id: u32,
        path: String,
        attrs: FileAttributes,
    ) -> Result<Status, Self::Error> {
        let resolved = self.resolve_path(&path);
        apply_attrs(
            &attrs,
            |size| {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&resolved)?
                    .set_len(size)
            },
            |mode| std::fs::set_permissions(&resolved, mode),
            |atime, mtime| {
                utimensat(
                    nix::fcntl::AT_FDCWD,
                    &resolved,
                    atime,
                    mtime,
                    UtimensatFlags::FollowSymlink,
                )
            },
            |uid, gid| nix::unistd::chown(&resolved, uid, gid),
        )
        .map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }

    async fn fsetstat(
        &mut self,
        id: u32,
        handle: String,
        attrs: FileAttributes,
    ) -> Result<Status, Self::Error> {
        let Some(OpenHandle::File(file)) = self.handles.get(&handle) else {
            return Err(StatusCode::BadMessage);
        };
        let file = file
            .try_clone()
            .await
            .map_err(|err| Self::map_io_error(&err))?
            .into_std()
            .await;
        apply_attrs(
            &attrs,
            |size| file.set_len(size),
            |mode| file.set_permissions(mode),
            |atime, mtime| futimens(file.as_fd(), atime, mtime),
            |uid, gid| nix::unistd::fchown(file.as_fd(), uid, gid),
        )
        .map_err(|err| Self::map_io_error(&err))?;
        Ok(ok_status(id))
    }
}

#[cfg(test)]
mod tests;
