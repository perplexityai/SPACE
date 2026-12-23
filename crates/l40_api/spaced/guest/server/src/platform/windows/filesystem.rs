//! File operations run synchronously under the provisioned account's token.
use super::{identity::Identity, path::LocalPath};
use pplx_space_guest_process::{
    IdempotencyKey,
    status::{ERROR_REASON_METADATA_KEY, GUEST_FILE_IN_USE, GUEST_STORAGE_FULL},
};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::*;
use std::os::windows::fs::{FileTypeExt, MetadataExt};
use std::{
    collections::HashMap,
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

type Stream<T> = std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<T, Status>> + Send>>;
const MAX_BYTES: usize = 16 * 1024 * 1024;
// Preserve the 15-minute retry horizon; bound record count and retained keys
// independently rather than evicting evidence under mutation pressure.
const MAX_MUTATION_RECORDS: usize = 16_384;
const MAX_MUTATION_KEY_BYTES: usize = 16 * 1024 * 1024;
const MUTATION_RETENTION: std::time::Duration = std::time::Duration::from_secs(900);
#[derive(Clone)]
pub(super) struct Filesystem {
    identity: Arc<Identity>,
    admission: super::execution::Admission,
    slots: Arc<Semaphore>,
    uploads: Arc<Semaphore>,
    mutations: Arc<Mutex<HashMap<IdempotencyKey, Mutation>>>,
    tasks: tokio_util::task::TaskTracker,
}
struct Mutation {
    fingerprint: blake3::Hash,
    outcome: Option<Result<u64, Status>>,
    completed: Option<std::time::Instant>,
}
impl Filesystem {
    pub(super) fn new(
        identity: Arc<Identity>,
        tasks: tokio_util::task::TaskTracker,
        admission: super::execution::Admission,
    ) -> Self {
        Self {
            identity,
            admission,
            tasks,
            slots: Arc::new(Semaphore::new(8)),
            uploads: Arc::new(Semaphore::new(4)),
            mutations: Arc::default(),
        }
    }
    pub(super) fn has_update_obligations(&self) -> bool {
        let Ok(mut records) = self.mutations.lock() else {
            return true;
        };
        records.retain(|_, record| {
            !record
                .completed
                .is_some_and(|at| at.elapsed() >= MUTATION_RETENTION)
        });
        !records.is_empty()
    }
    pub(super) async fn discover(&self, user: Option<String>) -> Result<DiscoverResponse, Status> {
        self.identity.check_user(user.as_deref())?;
        let instance_id = self.admission.instance_id().to_owned();
        self.work(move |identity| {
            let home = identity
                .home
                .to_str()
                .ok_or_else(|| Status::internal("guest path is not UTF-8"))?;
            Ok(DiscoverResponse {
                instance_id,
                architecture: std::env::consts::ARCH.to_owned(),
                path_style: PathStyle::Windows as i32,
                home_directory: home.to_owned(),
                default_working_directory: home.to_owned(),
                shells: shells(),
                default_output_retention: Some(
                    super::process::PROCESS_RETENTION.try_into().map_err(|_| {
                        Status::internal("process retention is not a wire duration")
                    })?,
                ),
                max_output_retention: Some(
                    super::process::PROCESS_RETENTION.try_into().map_err(|_| {
                        Status::internal("process retention is not a wire duration")
                    })?,
                ),
                platform: None,
                confinement_available: false,
            })
        })
        .await
    }
    fn path(&self, path: &str, user: Option<&str>) -> Result<LocalPath, Status> {
        self.identity.check_user(user)?;
        LocalPath::parse(path, &self.identity.home)
    }
    async fn work<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Identity) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let admission = self.admission.admit()?;
        self.work_admitted(admission, work).await
    }
    fn slot(&self) -> Result<tokio::sync::OwnedSemaphorePermit, Status> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("Windows filesystem busy"))
    }
    // An accepted stream keeps its admission while moving into a worker. A
    // concurrent idle probe may close the gate, but cannot revoke this work.
    async fn work_admitted<T: Send + 'static>(
        &self,
        admission: tokio_util::task::task_tracker::TaskTrackerToken,
        work: impl FnOnce(&Identity) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let permit = self.slot()?;
        let identity = self.identity.clone();
        self.tasks
            .spawn_blocking(move || {
                let _permit = permit;
                let _admission = admission;
                work(&identity)
            })
            .await
            .map_err(|_| Status::internal("Windows file worker failed"))?
    }
    async fn mutation(
        &self,
        admission: tokio_util::task::task_tracker::TaskTrackerToken,
        key: Option<String>,
        fingerprint: blake3::Hash,
        work: impl FnOnce(&Identity) -> io::Result<u64> + Send + 'static,
    ) -> Result<u64, Status> {
        let key = key
            .map(IdempotencyKey::parse)
            .transpose()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let records = self.mutations.clone();
        self.work_admitted(admission, move |identity| {
            if let Some(key) = &key {
                let mut records = records
                    .lock()
                    .map_err(|_| Status::internal("file mutation journal poisoned"))?;
                if let Some(record) = records.get(key) {
                    if record.fingerprint != fingerprint {
                        return Err(Status::already_exists(
                            "idempotency key reused for different file mutation",
                        ));
                    }
                    return record.outcome.clone().unwrap_or_else(|| {
                        Err(Status::failed_precondition(
                            "file mutation pending or outcome unknown",
                        ))
                    });
                }
                // Pending/uncertain mutations are never evicted and replayed.
                records.retain(|_, record| {
                    !record
                        .completed
                        .is_some_and(|t| t.elapsed() >= MUTATION_RETENTION)
                });
                if records.len() >= MAX_MUTATION_RECORDS
                    || records.keys().map(|k| k.as_str().len()).sum::<usize>() + key.as_str().len()
                        > MAX_MUTATION_KEY_BYTES
                {
                    return Err(Status::resource_exhausted("file mutation journal full"));
                }
                records.insert(
                    key.clone(),
                    Mutation {
                        fingerprint,
                        outcome: None,
                        completed: None,
                    },
                );
            }
            let outcome = identity.run(|| work(identity)).map_err(io_status);
            if let Some(key) = key
                && let Ok(mut records) = records.lock()
                && let Some(record) = records.get_mut(&key)
            {
                record.outcome = Some(outcome.clone());
                record.completed = Some(std::time::Instant::now());
            }
            outcome
        })
        .await
    }
}
/// The installed command interpreters. `cmd.exe` is the system's default.
fn shells() -> Vec<Shell> {
    [
        ("SystemRoot", "System32\\cmd.exe", true),
        (
            "SystemRoot",
            "System32\\WindowsPowerShell\\v1.0\\powershell.exe",
            false,
        ),
        ("ProgramFiles", "PowerShell\\7\\pwsh.exe", false),
    ]
    .into_iter()
    .filter_map(|(root, path, is_default)| {
        let path = std::path::PathBuf::from(std::env::var_os(root)?).join(path);
        path.is_file().then_some(Shell {
            path: path.into_os_string().into_string().ok()?,
            is_default,
        })
    })
    .collect()
}
fn fingerprint<T: prost::Message>(kind: &str, request: &T) -> blake3::Hash {
    let mut h = blake3::Hasher::new();
    h.update(kind.as_bytes());
    h.update(&request.encode_to_vec());
    h.finalize()
}

fn remove_entry(path: &Path, recursive: bool) -> io::Result<()> {
    let kind = std::fs::symlink_metadata(path)?.file_type();
    if kind.is_symlink_dir() || (kind.is_dir() && !recursive) {
        std::fs::remove_dir(path)
    } else if kind.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}
pub(super) fn io_status(e: io::Error) -> Status {
    use windows_sys::Win32::Foundation::{ERROR_LOCK_VIOLATION, ERROR_SHARING_VIOLATION};
    if matches!(
        e.raw_os_error().and_then(|code| u32::try_from(code).ok()),
        Some(ERROR_LOCK_VIOLATION | ERROR_SHARING_VIOLATION)
    ) {
        let mut status = Status::failed_precondition("guest file is in use");
        status.metadata_mut().insert(
            ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(GUEST_FILE_IN_USE),
        );
        return status;
    }
    if e.kind() == io::ErrorKind::StorageFull {
        let mut status = Status::resource_exhausted("guest storage is full");
        status.metadata_mut().insert(
            ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(GUEST_STORAGE_FULL),
        );
        return status;
    }

    match e.kind() {
        io::ErrorKind::NotFound => Status::not_found("guest path not found"),
        io::ErrorKind::PermissionDenied => Status::permission_denied("guest access denied"),
        io::ErrorKind::AlreadyExists => Status::already_exists("guest path exists"),
        io::ErrorKind::NotADirectory => {
            Status::failed_precondition("guest path is not a directory")
        }
        io::ErrorKind::DirectoryNotEmpty => {
            Status::failed_precondition("guest directory is not empty")
        }
        io::ErrorKind::CrossesDevices => {
            Status::failed_precondition("guest rename crosses volumes")
        }
        io::ErrorKind::OutOfMemory => {
            Status::resource_exhausted("Windows filesystem capacity exceeded")
        }
        io::ErrorKind::InvalidInput => Status::invalid_argument("invalid guest file operation"),
        _ => Status::internal(format!("Windows file operation failed: {e}")),
    }
}

#[cfg(test)]
mod tests;
fn info(path: &Path, name: Option<String>) -> io::Result<FileInfo> {
    info_from_metadata(path, name, std::fs::symlink_metadata(path)?)
}
fn info_from_metadata(
    path: &Path,
    name: Option<String>,
    m: std::fs::Metadata,
) -> io::Result<FileInfo> {
    let file_type = if m.file_type().is_symlink() {
        FileType::Symlink
    } else if m.is_dir() {
        FileType::Directory
    } else if m.is_file() {
        FileType::File
    } else {
        FileType::Other
    };
    Ok(FileInfo {
        path: path
            .to_str()
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "guest filename is not UTF-8")
            })?
            .to_owned(),
        name,
        file_type: file_type as i32,
        size_bytes: m.len(),
        mode: 0,
        owner_uid: 0,
        owner_gid: 0,
        modified_at: m
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| prost_types::Timestamp {
                seconds: d.as_secs() as i64,
                nanos: d.subsec_nanos() as i32,
            }),
        symlink_target: None,
        link_count: None,
        windows_metadata: Some(WindowsFileMetadata {
            owner_sid: None,
            attributes: m.file_attributes(),
        }),
    })
}
struct Entries {
    events: tokio::sync::mpsc::Sender<Result<WalkEvent, Status>>,
    shutdown: tokio_util::sync::CancellationToken,
}
impl Entries {
    /// Waits for the reader, but not past shutdown.
    fn send(&self, event: Result<WalkEvent, Status>) -> Result<(), Status> {
        tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => Err(Status::unavailable("file walk cancelled")),
                sent = self.events.send(event) => {
                    sent.map_err(|_| Status::cancelled("file walk reader is gone"))
                }
            }
        })
    }
}
impl pplx_space_spaced_guest_file_discovery::Visitor for Entries {
    fn describe(&self, path: &Path, metadata: &std::fs::Metadata) -> Result<FileInfo, Status> {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_owned);
        info_from_metadata(path, name, metadata.clone()).map_err(io_status)
    }
    fn io_status(&self, error: io::Error) -> Status {
        io_status(error)
    }
    fn cancelled(&self) -> bool {
        self.shutdown.is_cancelled() || self.events.is_closed()
    }
    fn deliver(&mut self, entry: FileInfo) -> Result<(), Status> {
        self.send(Ok(WalkEvent {
            event: Some(walk_event::Event::Entry(entry)),
        }))
    }
}
/// Windows resolves to a `\\?\` path, which requests do not accept.
fn local_path(path: &Path) -> io::Result<String> {
    path.to_str()
        .and_then(|path| path.strip_prefix(r"\\?\"))
        .filter(|path| !path.starts_with(r"UNC\"))
        .map(str::to_owned)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "path does not resolve to a local drive",
            )
        })
}
fn write_file(path: &Path, data: &[u8], append: bool) -> io::Result<()> {
    if append {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        f.write_all(data)?;
        return f.sync_all();
    }
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    let temp = parent.join(format!(".space-write-{}", uuid::Uuid::now_v7()));
    let result = (|| {
        let mut f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp)?;
        f.write_all(data)?;
        f.sync_all()?;
        drop(f);
        let src = super::identity::wide(&temp.to_string_lossy()).map_err(io::Error::other)?;
        let dst = super::identity::wide(&path.to_string_lossy()).map_err(io::Error::other)?;
        // SAFETY: terminated paths remain live; impersonation is held by the caller.
        if unsafe {
            windows_sys::Win32::Storage::FileSystem::MoveFileExW(
                src.as_ptr(),
                dst.as_ptr(),
                windows_sys::Win32::Storage::FileSystem::MOVEFILE_REPLACE_EXISTING
                    | windows_sys::Win32::Storage::FileSystem::MOVEFILE_WRITE_THROUGH,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temp);
    }
    result
}
#[tonic::async_trait]
#[allow(deprecated)]
impl filesystem_server::Filesystem for Filesystem {
    type ListStream = Stream<LegacyDirEntry>;
    type ListInfoStream = Stream<FileInfo>;
    type ReadStream = Stream<FileChunk>;
    type WatchStream = Stream<FileEvent>;
    async fn stat(&self, _: Request<StatRequest>) -> Result<Response<LegacyStatResponse>, Status> {
        Err(super::unsupported("Windows requires StatInfo metadata"))
    }
    async fn list(&self, _: Request<ListRequest>) -> Result<Response<Self::ListStream>, Status> {
        Err(super::unsupported("Windows requires ListInfo metadata"))
    }
    async fn stat_info(&self, r: Request<StatRequest>) -> Result<Response<StatResponse>, Status> {
        let r = r.into_inner();
        let p = self.path(&r.path, r.user.as_deref())?;
        let info = self
            .work(move |i| i.run(|| info(p.as_path(), None)).map_err(io_status))
            .await?;
        Ok(Response::new(StatResponse { info: Some(info) }))
    }
    async fn list_info(
        &self,
        r: Request<ListRequest>,
    ) -> Result<Response<Self::ListInfoStream>, Status> {
        let admission = self.admission.admit()?;
        let r = r.into_inner();
        let p = self.path(&r.path, r.user.as_deref())?;
        let depth = r.depth.unwrap_or(1);
        if depth == 0 || depth > 32 {
            return Err(Status::invalid_argument("depth must be 1..32"));
        }
        let entries = self
            .work_admitted(admission.clone(), move |i| {
                i.run(|| {
                    let mut pending = vec![(p.as_path().to_path_buf(), depth)];
                    let mut entries = Vec::new();
                    let mut bytes = 0;
                    while let Some((dir, left)) = pending.pop() {
                        let children = match std::fs::read_dir(&dir) {
                            Ok(children) => children,
                            Err(error) if dir != p.as_path() && error.kind() == io::ErrorKind::NotFound => continue,
                            Err(error) => return Err(error),
                        };
                        for entry in children {
                            let entry = entry?;
                            let entry_info = info_from_metadata(
                                &entry.path(),
                                Some(entry.file_name().into_string().map_err(|_| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "guest filename is not UTF-8",
                                    )
                                })?),
                                entry.metadata()?,
                            )?;
                            bytes += entry_info.path.len()
                                + entry_info.name.as_ref().map_or(0, String::len);
                            if entries.len() >= 10_000 || bytes > 4 * 1024 * 1024 {
                                return Err(io::Error::new(
                                    io::ErrorKind::OutOfMemory,
                                    "directory listing bound exceeded",
                                ));
                            }
                            if left > 1
                                && entry_info.file_type == FileType::Directory as i32
                                && entry_info
                                    .windows_metadata
                                    .as_ref()
                                    .is_some_and(|m| m.attributes & windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT == 0)
                            {
                                pending.push((entry.path(), left - 1));
                            }
                            entries.push(entry_info);
                        }
                    }
                    Ok(entries)
                })
                .map_err(io_status)
            })
            .await?;
        Ok(Response::new(super::execution::retain_stream(
            Box::pin(tokio_stream::iter(entries.into_iter().map(Ok))),
            admission,
        )))
    }
    async fn read(&self, r: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let reply_admission = self.admission.admit()?;
        let r = r.into_inner();
        let p = self.path(&r.path, r.user.as_deref())?;
        let admission = reply_admission.clone();
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("Windows filesystem busy"))?;
        let identity = self.identity.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        self.tasks.spawn_blocking(move || {
            let _permit = permit;
            let _admission = admission;
            let result = identity.run(|| {
                let mut f = std::fs::File::open(p.as_path())?;
                f.seek(SeekFrom::Start(r.offset))?;
                let mut remain = r.length.unwrap_or(u64::MAX);
                while remain > 0 {
                    let mut data = vec![0; remain.min(64 * 1024) as usize];
                    let count = f.read(&mut data)?;
                    if count == 0 {
                        break;
                    }
                    data.truncate(count);
                    remain -= count as u64;
                    if tx
                        .blocking_send(Ok(FileChunk { data: data.into() }))
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(())
            });
            if let Err(e) = result {
                let _ = tx.blocking_send(Err(io_status(e)));
            }
        });
        Ok(Response::new(super::execution::retain_stream(
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx)),
            reply_admission,
        )))
    }
    async fn write(
        &self,
        r: Request<tonic::Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let admission = self.admission.admit()?;
        let _upload = self
            .uploads
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("too many file uploads"))?;
        let mut stream = r.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("write open missing"))?;
        let Some(write_request::Message::Open(mut open)) = first.message else {
            return Err(Status::invalid_argument("first write message must open"));
        };
        self.admission
            .require_instance(open.expected_instance_id.take().as_deref())?;
        if open.mode.is_some() {
            return Err(super::unsupported("Windows files have no POSIX mode"));
        }
        let p = self.path(&open.path, open.user.as_deref())?;
        if open.append && open.idempotency_key.is_none() {
            return Err(Status::failed_precondition(
                "append requires idempotency key",
            ));
        }
        let mut data = Vec::new();
        while let Some(message) = stream.message().await? {
            let Some(write_request::Message::Data(chunk)) = message.message else {
                return Err(Status::invalid_argument("write open repeated"));
            };
            if data.len().saturating_add(chunk.len()) > MAX_BYTES {
                return Err(Status::resource_exhausted("write exceeds 16 MiB"));
            }
            data.extend(chunk);
        }
        let mut h = blake3::Hasher::new();
        h.update(fingerprint("write", &open).as_bytes());
        h.update(&data);
        let fingerprint = h.finalize();
        let count = data.len() as u64;
        let bytes_written = self
            .mutation(admission, open.idempotency_key, fingerprint, move |_| {
                write_file(p.as_path(), &data, open.append)?;
                Ok(count)
            })
            .await?;
        Ok(Response::new(WriteResponse { bytes_written }))
    }
    async fn write_batch(
        &self,
        r: Request<WriteBatchRequest>,
    ) -> Result<Response<WriteBatchResponse>, Status> {
        let mut r = r.into_inner();
        self.admission
            .require_instance(r.expected_instance_id.take().as_deref())?;
        if r.entries.len() > pplx_space_guest_process::MAX_WRITE_BATCH_ENTRIES
            || r.entries.iter().map(|e| e.data.len()).sum::<usize>() > MAX_BYTES
        {
            return Err(Status::resource_exhausted("write batch exceeds bound"));
        }
        if r.entries.iter().any(|entry| entry.mode.is_some()) {
            return Err(super::unsupported("Windows files have no POSIX mode"));
        }
        let hash = fingerprint("batch", &r);
        let mut entries = Vec::new();
        for e in r.entries {
            if e.append && r.idempotency_key.is_none() {
                return Err(Status::failed_precondition(
                    "append requires idempotency key",
                ));
            }
            entries.push((self.path(&e.path, r.user.as_deref())?, e));
        }
        let count = entries.len() as u64;
        let files_written = self
            .mutation(
                self.admission.admit()?,
                r.idempotency_key,
                hash,
                move |_| {
                    for (p, e) in entries {
                        write_file(p.as_path(), &e.data, e.append)?;
                    }
                    Ok(count)
                },
            )
            .await?;
        Ok(Response::new(WriteBatchResponse { files_written }))
    }
    async fn mkdir(&self, r: Request<MkdirRequest>) -> Result<Response<MkdirResponse>, Status> {
        let r = r.into_inner();
        let p = self.path(&r.path, r.user.as_deref())?;
        self.work(move |identity| {
            identity
                .run(|| {
                    let result = if r.parents {
                        if let Some(parent) = p.as_path().parent() {
                            std::fs::create_dir_all(parent)?;
                        }
                        std::fs::create_dir(p.as_path())
                    } else {
                        std::fs::create_dir(p.as_path())
                    };
                    match result {
                        Err(e)
                            if e.kind() == io::ErrorKind::AlreadyExists
                                && r.exist_ok
                                && p.as_path().is_dir() =>
                        {
                            Ok(())
                        }
                        other => other,
                    }
                })
                .map_err(io_status)
        })
        .await?;
        Ok(Response::new(MkdirResponse {}))
    }
    async fn remove(&self, r: Request<RemoveRequest>) -> Result<Response<RemoveResponse>, Status> {
        let r = r.into_inner();
        let p = self.path(&r.path, r.user.as_deref())?;
        self.work(move |identity| {
            identity
                .run(|| {
                    let result = remove_entry(p.as_path(), r.recursive);
                    match result {
                        Err(e) if e.kind() == io::ErrorKind::NotFound && r.missing_ok => Ok(()),
                        other => other,
                    }
                })
                .map_err(io_status)
        })
        .await?;
        Ok(Response::new(RemoveResponse {}))
    }
    async fn rename(&self, r: Request<RenameRequest>) -> Result<Response<RenameResponse>, Status> {
        let mut r = r.into_inner();
        self.admission
            .require_instance(r.expected_instance_id.take().as_deref())?;
        let a = self.path(&r.old_path, r.user.as_deref())?;
        let b = self.path(&r.new_path, r.user.as_deref())?;
        let hash = fingerprint("rename", &r);
        self.mutation(
            self.admission.admit()?,
            r.idempotency_key,
            hash,
            move |_| {
                std::fs::rename(a.as_path(), b.as_path())?;
                Ok(0)
            },
        )
        .await?;
        Ok(Response::new(RenameResponse {}))
    }
    async fn canonicalize(
        &self,
        r: Request<CanonicalizeRequest>,
    ) -> Result<Response<CanonicalizeResponse>, Status> {
        let r = r.into_inner();
        let path = self.path(&r.path, r.user.as_deref())?;
        let within = r
            .within
            .map(|within| self.path(&within, r.user.as_deref()))
            .transpose()?;
        self.work(move |i| {
            i.run(|| {
                let resolved = pplx_space_spaced_guest_file_discovery::canonicalize(
                    path.as_path(),
                    within.as_ref().map(LocalPath::as_path),
                )?;
                Ok(CanonicalizeResponse {
                    path: local_path(&resolved.path)?,
                    file_type: info_from_metadata(&resolved.path, None, resolved.metadata)?
                        .file_type,
                    contained: resolved.contained,
                })
            })
            .map_err(io_status)
        })
        .await
        .map(Response::new)
    }
    type WalkStream = Stream<WalkEvent>;
    async fn walk(&self, r: Request<WalkRequest>) -> Result<Response<Self::WalkStream>, Status> {
        let admission = self.admission.admit()?;
        let r = r.into_inner();
        let root = self.path(&r.root, r.user.as_deref())?;
        let walk = pplx_space_spaced_guest_file_discovery::Walk::new(&r)?;
        let permit = self.slot()?;
        let identity = self.identity.clone();
        let (events, receiver) = tokio::sync::mpsc::channel(32);
        let mut entries = Entries {
            events,
            shutdown: self.admission.shutdown(),
        };
        // The stream starts before the walk ends, so a long walk is not held
        // to the host's deadline for the call. The worker keeps the slot until
        // it stops, and the admission is held until the response closes too.
        let worker_admission = admission.clone();
        self.tasks.spawn_blocking(move || {
            let _permit = permit;
            let _admission = worker_admission;
            let last = identity
                .run(|| Ok(walk.run(root.as_path(), &mut entries)))
                .map_err(io_status)
                .and_then(|summary| summary)
                .map(|summary| WalkEvent {
                    event: Some(walk_event::Event::Summary(summary)),
                });
            let _ = entries.send(last);
        });
        Ok(Response::new(super::execution::retain_stream(
            Box::pin(tokio_stream::wrappers::ReceiverStream::new(receiver)),
            admission,
        )))
    }
    async fn normalize_watch_root(
        &self,
        _: Request<NormalizeWatchRootRequest>,
    ) -> Result<Response<NormalizeWatchRootResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn create_watcher(
        &self,
        _: Request<CreateWatcherRequest>,
    ) -> Result<Response<CreateWatcherResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn get_watcher_events(
        &self,
        _: Request<GetWatcherEventsRequest>,
    ) -> Result<Response<GetWatcherEventsResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn remove_watcher(
        &self,
        _: Request<RemoveWatcherRequest>,
    ) -> Result<Response<RemoveWatcherResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn enable_file_changes(
        &self,
        _: Request<EnableFileChangesRequest>,
    ) -> Result<Response<EnableFileChangesResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn disable_file_changes(
        &self,
        _: Request<DisableFileChangesRequest>,
    ) -> Result<Response<DisableFileChangesResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn get_modified_files(
        &self,
        _: Request<GetModifiedFilesRequest>,
    ) -> Result<Response<GetModifiedFilesResponse>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
    async fn watch(&self, _: Request<WatchRequest>) -> Result<Response<Self::WatchStream>, Status> {
        Err(super::unsupported("Windows file watches are not qualified"))
    }
}
