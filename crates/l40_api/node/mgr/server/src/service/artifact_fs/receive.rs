use std::fs::File;
use std::path::Path;

use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::{btrfs, directory, error, remove_at, trusted_paths};

const SALVAGE_SEARCH_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);

fn find_complete_stream_within(
    stream: &File,
    parent: Option<uuid::Uuid>,
    cancel: Option<&CancellationToken>,
    budget: std::time::Duration,
) -> Result<Option<u64>, Status> {
    let deadline = std::time::Instant::now() + budget;
    let cancelled = || cancel.is_some_and(CancellationToken::is_cancelled);
    let stopped = || cancelled() || std::time::Instant::now() >= deadline;
    let complete = crate::service::btrfs_send_stream::last_complete_stream_expecting_parent(
        stream, parent, &stopped,
    )
    .map_err(error)?;
    if cancelled() {
        return Err(Status::cancelled(
            "btrfs receive cancelled while looking for a complete stream",
        ));
    }
    if std::time::Instant::now() >= deadline {
        return Err(Status::deadline_exceeded(
            "btrfs receive timed out while looking for a complete stream",
        ));
    }
    Ok(complete)
}

pub(in crate::service) struct ReceiveRoot {
    directory: File,
}

impl ReceiveRoot {
    pub(in crate::service) fn open(path: &Path) -> Result<Self, Status> {
        Ok(Self {
            directory: trusted_paths::open_directory(path)?,
        })
    }

    pub(in crate::service) fn stream(&self) -> Result<File, Status> {
        let snapshot = directory(&self.directory, "snapshot".as_ref()).map_err(error)?;
        trusted_paths::open_regular_file(&snapshot, "rootfs.btrfs-send".as_ref())
    }

    /// Receive the staged stream. A node-manager that predates the framing
    /// check on upload could store a send the kernel restarted mid-pipe: its
    /// partial output followed by a complete stream of the same read-only
    /// snapshot, which `btrfs receive` rejects. When the receive fails and the
    /// staged stream is one, receive its complete stream instead. Returns the
    /// offset received from when it salvaged one.
    ///
    /// `parent` is what the staged stream's first command names, matched to a
    /// template by the caller; every stream received here must name it too.
    /// When `salvaged_offset` is `Some(offset)` (recovered during parent
    /// lookup), seek directly to `offset` without re-scanning; the stream is
    /// still cloned into a private inode and fully validated from `offset`.
    pub(in crate::service) fn receive_staged(
        &self,
        parent: Option<uuid::Uuid>,
        salvaged_offset: Option<u64>,
        max_bytes: Option<u64>,
        cancel: Option<&CancellationToken>,
    ) -> Result<Option<u64>, Status> {
        if let Some(offset) = salvaged_offset.filter(|offset| *offset > 0) {
            use std::io::{Seek, SeekFrom};
            let mut stream = self.stream()?;
            stream.seek(SeekFrom::Start(offset)).map_err(error)?;
            return match self.receive_with_rejection(stream, parent, max_bytes, cancel) {
                Ok(()) => Ok(Some(offset)),
                Err((status, rejection)) => {
                    if let Some(reason) = rejection {
                        crate::metrics::node_manager::btrfs_receive_stream_rejected(reason);
                    }
                    Err(status)
                }
            };
        }
        let (failure, first_rejection) =
            match self.receive_with_rejection(self.stream()?, parent, max_bytes, cancel) {
                Ok(()) => return Ok(None),
                Err((status, _))
                    if matches!(
                        status.code(),
                        tonic::Code::Cancelled | tonic::Code::DeadlineExceeded
                    ) =>
                {
                    return Err(status);
                }
                Err(failed) => failed,
            };
        let mut stream = self.stream()?;
        let complete = find_complete_stream_within(&stream, parent, cancel, SALVAGE_SEARCH_BUDGET)?;
        match complete {
            Some(offset) if offset > 0 => {
                use std::io::{Seek, SeekFrom};
                stream.seek(SeekFrom::Start(offset)).map_err(error)?;
                match self.receive_with_rejection(stream, parent, max_bytes, cancel) {
                    Ok(()) => Ok(Some(offset)),
                    Err((status, second_rejection)) => {
                        if let Some(reason) = second_rejection.or(first_rejection) {
                            crate::metrics::node_manager::btrfs_receive_stream_rejected(reason);
                        }
                        Err(status)
                    }
                }
            }
            _ => {
                if let Some(reason) = first_rejection {
                    crate::metrics::node_manager::btrfs_receive_stream_rejected(reason);
                }
                Err(failure)
            }
        }
    }

    #[cfg(test)]
    pub(in crate::service) fn receive(
        &self,
        stream: File,
        parent: Option<uuid::Uuid>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), Status> {
        self.receive_with_rejection(stream, parent, None, cancel)
            .map_err(|(status, rejection)| {
                if let Some(reason) = rejection {
                    crate::metrics::node_manager::btrfs_receive_stream_rejected(reason);
                }
                status
            })
    }

    fn receive_with_rejection(
        &self,
        stream: File,
        parent: Option<uuid::Uuid>,
        max_bytes: Option<u64>,
        cancel: Option<&CancellationToken>,
    ) -> Result<
        (),
        (
            Status,
            Option<crate::metrics::node_manager::BtrfsSendStreamRejection>,
        ),
    > {
        let deadline = std::time::Instant::now() + crate::host_command::MUTATION_BUDGET;
        let stream = ValidatedStream::prepare(
            &self.directory,
            &stream,
            parent,
            max_bytes,
            cancel,
            deadline,
        )
        .map_err(PrepareError::into_status_and_rejection)?;
        self.receive_validated(stream, cancel)
            .map_err(|status| (status, None))
    }

    fn run_receiver(
        &self,
        stdin: File,
        budget: std::time::Duration,
        cancel: Option<&CancellationToken>,
    ) -> Result<std::process::Output, Status> {
        let mut command = std::process::Command::new("btrfs");
        configure_receiver(&mut command, &self.directory).map_err(error)?;
        crate::host_command::stream_in_namespace(
            &mut command,
            budget,
            std::process::Stdio::from(stdin),
            std::process::Stdio::piped(),
            cancel,
        )
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::TimedOut => {
                Status::deadline_exceeded(format!("btrfs receive timed out: {err}"))
            }
            std::io::ErrorKind::Interrupted
                if cancel.is_some_and(CancellationToken::is_cancelled) =>
            {
                Status::cancelled(format!("btrfs receive cancelled: {err}"))
            }
            _ => Status::unavailable(format!("btrfs receive failed: {err}")),
        })
    }

    fn publish_received_instance(&self) -> Result<(), Status> {
        let received = directory(&self.directory, "instance.ro".as_ref()).map_err(error)?;
        let rootfs = trusted_paths::open_regular_file(&received, "rootfs.ext4".as_ref())?;
        pplx_space_sandbox_model::sandbox_storage::validate_rootfs_bytes(
            rootfs.metadata().map_err(error)?.len(),
        )
        .map_err(error)?;
        btrfs::set_readonly(&received, false).map_err(error)?;
        nix::fcntl::renameat(&self.directory, "instance.ro", &self.directory, "instance")
            .map_err(error)?;
        self.directory.sync_all().map_err(error)
    }

    /// Reject streamed receives into a restore scope that already contains a
    /// published `instance` or canonical-root exchange receipt.
    ///
    /// After `sbx-mgr` exchanges a restore scope with the canonical sandbox
    /// root, the scope path temporarily holds the displaced prior canonical
    /// disk until cleanup. Refusing to overwrite or remove any pre-existing
    /// instance ensures a delayed or replayed `BtrfsReceiveStream` RPC can
    /// never destroy a retained predecessor or an already-published candidate,
    /// while still accepting the `snapshot/` + `snapshots/` layout prepared by
    /// `sbx-mgr` before rootfs staging.
    #[cfg(target_os = "linux")]
    fn ensure_fresh_restore_target(&self) -> Result<(), Status> {
        use nix::errno::Errno;
        use nix::fcntl::AtFlags;
        use nix::sys::stat::fstatat;

        for marker in ["instance", ".canonical-restore-exchange.json"] {
            match fstatat(&self.directory, marker, AtFlags::AT_SYMLINK_NOFOLLOW) {
                Ok(_) => {
                    return Err(Status::failed_precondition(format!(
                        "restore scope already contains {marker}; refusing to overwrite"
                    )));
                }
                Err(Errno::ENOENT) => {}
                Err(errno) => return Err(error(std::io::Error::from(errno))),
            }
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn publish_received_instance_noreplace(&self) -> Result<(), Status> {
        self.ensure_fresh_restore_target()?;
        let received = directory(&self.directory, "instance.ro".as_ref()).map_err(error)?;
        let rootfs = trusted_paths::open_regular_file(&received, "rootfs.ext4".as_ref())?;
        pplx_space_sandbox_model::sandbox_storage::validate_rootfs_bytes(
            rootfs.metadata().map_err(error)?.len(),
        )
        .map_err(error)?;
        btrfs::set_readonly(&received, false).map_err(error)?;
        publish_entry_noreplace(&self.directory, File::sync_all)
    }

    fn receive_validated(
        &self,
        stream: ValidatedStream,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), Status> {
        // Validation has its own bounded allowance; keep the full mutation
        // budget for scrub and receive regardless of how large the stream is.
        let deadline = std::time::Instant::now() + crate::host_command::MUTATION_BUDGET;
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(Status::cancelled("btrfs receive cancelled before scrub"));
        }
        remove_at(&self.directory, "instance".as_ref())?;
        remove_at(&self.directory, "instance.ro".as_ref())?;
        let budget = deadline
            .checked_duration_since(std::time::Instant::now())
            .ok_or_else(|| Status::deadline_exceeded("btrfs receive timed out before execution"))?;
        let output = self.run_receiver(stream.0, budget, cancel)?;
        if !output.status.success() {
            return Err(Status::internal(format!(
                "btrfs receive exited with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr),
            )));
        }
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(Status::cancelled(
                "btrfs receive cancelled before publication",
            ));
        }
        self.publish_received_instance()
    }

    /// Receive a btrfs send stream directly from an in-memory chunk channel
    /// into `btrfs receive` without staging `rootfs.btrfs-send` on disk.
    ///
    /// Every command is validated through `ValidatingCommandFilter` (protocol
    /// v1 magic, allowed opcodes 1..=22, length <= 1 MiB, per-command CRC-32C,
    /// exact `END`, no trailing data) BEFORE any of its bytes are written to
    /// `btrfs receive`'s stdin pipe. Partial `instance.ro` is removed on any
    /// framing, stream, or receiver error before returning.
    #[cfg(target_os = "linux")]
    pub(in crate::service) fn receive_streamed(
        &self,
        initial_validated: &[u8],
        mut chunks: tokio::sync::mpsc::Receiver<Result<Vec<u8>, Status>>,
        filter: &mut crate::service::btrfs_send_stream::ValidatingCommandFilter,
        budget: std::time::Duration,
        cancel: Option<&CancellationToken>,
        receiver_failed: &CancellationToken,
    ) -> Result<(), Status> {
        use std::io::Write;

        use nix::fcntl::OFlag;
        use nix::unistd::pipe2;

        use crate::service::btrfs_send_stream::FilterError;

        struct CancelOnErrorOrPanic<'a> {
            token: &'a CancellationToken,
            armed: bool,
        }
        impl<'a> CancelOnErrorOrPanic<'a> {
            fn new(token: &'a CancellationToken) -> Self {
                Self { token, armed: true }
            }
            fn disarm(&mut self) {
                self.armed = false;
            }
        }
        impl Drop for CancelOnErrorOrPanic<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.token.cancel();
                }
            }
        }

        let deadline = std::time::Instant::now() + budget;
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            receiver_failed.cancel();
            return Err(Status::cancelled("btrfs receive cancelled before scrub"));
        }
        if let Err(err) = self.ensure_fresh_restore_target() {
            receiver_failed.cancel();
            return Err(err);
        }
        if let Err(err) = remove_at(&self.directory, "instance.ro".as_ref()) {
            receiver_failed.cancel();
            return Err(err);
        }
        let remaining_budget = deadline
            .checked_duration_since(std::time::Instant::now())
            .ok_or_else(|| {
                receiver_failed.cancel();
                Status::deadline_exceeded("btrfs receive timed out before execution")
            })?;

        let (pipe_rx, pipe_tx) = pipe2(OFlag::O_CLOEXEC).map_err(|err| {
            receiver_failed.cancel();
            error(err)
        })?;
        let pipe_rx_file = File::from(pipe_rx);
        let mut pipe_tx_file = Some(File::from(pipe_tx));
        let child_cancel = cancel
            .map(CancellationToken::child_token)
            .unwrap_or_default();

        let (feed_outcome, receiver_outcome) = std::thread::scope(|scope| {
            let child_cancel_ref = &child_cancel;
            let receiver_handle = scope.spawn(move || {
                // Signal `receiver_failed` on receiver error, nonzero exit, or
                // panic. Clean `btrfs receive -e` exit at `END` disarms the
                // guard so the feeder keeps verifying remaining client input
                // until clean RPC EOF and never discards trailing bytes or
                // transport errors.
                let mut guard = CancelOnErrorOrPanic::new(receiver_failed);
                let res = self.run_receiver(pipe_rx_file, remaining_budget, Some(child_cancel_ref));
                if res.as_ref().is_ok_and(|output| output.status.success()) {
                    guard.disarm();
                }
                res
            });

            let mut feed_err: Option<Status> = None;
            let mut pipe_broken = false;

            if let Some(writer) = pipe_tx_file.as_mut()
                && !initial_validated.is_empty()
                && let Err(io_err) = writer.write_all(initial_validated)
            {
                if io_err.kind() == std::io::ErrorKind::BrokenPipe {
                    pipe_broken = true;
                } else {
                    feed_err = Some(error(io_err));
                }
            }

            if feed_err.is_none() && !pipe_broken {
                while let Some(item) = chunks.blocking_recv() {
                    if cancel.is_some_and(CancellationToken::is_cancelled) {
                        feed_err = Some(Status::cancelled("btrfs receive cancelled during stream"));
                        break;
                    }
                    let chunk = match item {
                        Ok(chunk) => chunk,
                        Err(status) => {
                            feed_err = Some(status);
                            break;
                        }
                    };
                    if chunk.is_empty() {
                        continue;
                    }
                    let Some(writer) = pipe_tx_file.as_mut() else {
                        break;
                    };
                    enum FeedEmitError {
                        Io(std::io::Error),
                        ExtraSubvolume,
                    }
                    match filter.feed(&chunk, |validated| {
                        // Reject any secondary SUBVOL (1) or SNAPSHOT (2)
                        // command before writing a single byte to `btrfs
                        // receive`, guaranteeing only the validated initial
                        // `instance.ro` subvolume can ever be created.
                        if let Some(&[c0, c1]) = validated.get(4..6)
                            && matches!(u16::from_le_bytes([c0, c1]), 1 | 2)
                        {
                            return Err(FeedEmitError::ExtraSubvolume);
                        }
                        writer.write_all(validated).map_err(FeedEmitError::Io)
                    }) {
                        Ok(()) => {}
                        Err(FilterError::Framing(framing_err)) => {
                            crate::metrics::node_manager::btrfs_receive_stream_rejected(
                                crate::service::btrfs_send_transport::framing_rejection(
                                    &framing_err,
                                ),
                            );
                            feed_err = Some(Status::invalid_argument(format!(
                                "invalid btrfs send stream: {framing_err}"
                            )));
                            break;
                        }
                        Err(FilterError::Emit(FeedEmitError::ExtraSubvolume)) => {
                            crate::metrics::node_manager::btrfs_receive_stream_rejected(
                                crate::metrics::node_manager::BtrfsSendStreamRejection::Subvolume,
                            );
                            feed_err = Some(Status::invalid_argument(
                                "invalid btrfs send stream: multiple subvolume commands are not permitted",
                            ));
                            break;
                        }
                        Err(FilterError::Emit(FeedEmitError::Io(io_err)))
                            if io_err.kind() == std::io::ErrorKind::BrokenPipe =>
                        {
                            pipe_broken = true;
                            break;
                        }
                        Err(FilterError::Emit(FeedEmitError::Io(io_err))) => {
                            feed_err = Some(error(io_err));
                            break;
                        }
                    }
                }
            }

            if feed_err.is_none()
                && !pipe_broken
                && !receiver_failed.is_cancelled()
                && let Err(framing_err) = filter.finish()
            {
                crate::metrics::node_manager::btrfs_receive_stream_rejected(
                    crate::service::btrfs_send_transport::framing_rejection(&framing_err),
                );
                feed_err = Some(Status::invalid_argument(format!(
                    "invalid btrfs send stream: {framing_err}"
                )));
            }

            // Close stdin pipe before joining receiver so `btrfs receive` sees
            // EOF on normal completion or exits promptly after child_cancel.
            drop(pipe_tx_file.take());
            if feed_err.is_some() {
                child_cancel.cancel();
            }

            let receiver_result = receiver_handle
                .join()
                .unwrap_or_else(|_| Err(Status::internal("btrfs receive worker panicked")));
            (feed_err, receiver_result)
        });

        if let Some(status) = feed_outcome {
            let _ = remove_at(&self.directory, "instance.ro".as_ref());
            return Err(status);
        }

        let output = receiver_outcome.inspect_err(|_| {
            let _ = remove_at(&self.directory, "instance.ro".as_ref());
        })?;
        if !output.status.success() {
            let _ = remove_at(&self.directory, "instance.ro".as_ref());
            return Err(Status::internal(format!(
                "btrfs receive exited with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr),
            )));
        }
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            let _ = remove_at(&self.directory, "instance.ro".as_ref());
            return Err(Status::cancelled(
                "btrfs receive cancelled before publication",
            ));
        }
        if std::time::Instant::now() >= deadline {
            let _ = remove_at(&self.directory, "instance.ro".as_ref());
            return Err(Status::deadline_exceeded(
                "btrfs receive timed out before publication",
            ));
        }
        let publish = self.publish_received_instance_noreplace();
        if publish.is_err() {
            let _ = remove_at(&self.directory, "instance.ro".as_ref());
        }
        publish
    }

    #[cfg(not(target_os = "linux"))]
    pub(in crate::service) fn receive_streamed(
        &self,
        _initial_validated: &[u8],
        _chunks: tokio::sync::mpsc::Receiver<Result<Vec<u8>, Status>>,
        _filter: &mut crate::service::btrfs_send_stream::ValidatingCommandFilter,
        _budget: std::time::Duration,
        _cancel: Option<&CancellationToken>,
        _receiver_failed: &CancellationToken,
    ) -> Result<(), Status> {
        Err(error("btrfs receive requires Linux"))
    }
}

#[cfg(target_os = "linux")]
fn publish_entry_noreplace(
    directory: &File,
    sync_dir: impl FnOnce(&File) -> std::io::Result<()>,
) -> Result<(), Status> {
    match rustix::fs::renameat_with(
        directory,
        "instance.ro",
        directory,
        "instance",
        rustix::fs::RenameFlags::NOREPLACE,
    ) {
        Ok(()) => {}
        Err(rustix::io::Errno::EXIST) => {
            return Err(Status::failed_precondition(
                "restore scope already contains instance; refusing to overwrite",
            ));
        }
        Err(errno) => return Err(error(std::io::Error::from(errno))),
    }
    if let Err(sync_err) = sync_dir(directory) {
        // `RENAME_NOREPLACE` succeeded above, proving this call created
        // `instance`; roll back only our own publication so retries are not
        // blocked by an un-synced orphan.
        let _ = remove_at(directory, "instance".as_ref());
        return Err(error(sync_err));
    }
    Ok(())
}

#[derive(Debug)]
enum PrepareError {
    Framing(crate::service::btrfs_send_stream::FramingError),
    Rejected(
        Status,
        crate::metrics::node_manager::BtrfsSendStreamRejection,
    ),
    Status(Status),
}

impl PrepareError {
    fn into_status_and_rejection(
        self,
    ) -> (
        Status,
        Option<crate::metrics::node_manager::BtrfsSendStreamRejection>,
    ) {
        match self {
            Self::Framing(error) => {
                let reason = crate::service::btrfs_send_transport::framing_rejection(&error);
                (
                    Status::invalid_argument(format!("btrfs send stream rejected: {error}")),
                    Some(reason),
                )
            }
            Self::Rejected(status, reason) => (status, Some(reason)),
            Self::Status(status) => (status, None),
        }
    }
}

/// Validate `stream` starting at `offset` against v1 framing, the expected
/// parent, the admitted size bound (if supplied), and the requirement that the
/// first command names `instance.ro`, then rewind to `offset`.
#[cfg(target_os = "linux")]
fn validate_stream_from(
    stream: &mut File,
    offset: u64,
    parent: Option<uuid::Uuid>,
    max_bytes: Option<u64>,
    cancel: Option<&CancellationToken>,
    deadline: std::time::Instant,
) -> Result<(), PrepareError> {
    use std::io::{Read, Seek};

    use super::super::btrfs_send_stream::SendStreamFraming;

    const STREAM_HEADER_LEN: usize = 17;
    const COMMAND_HEADER_LEN: usize = 10;

    let check_budget = || {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(PrepareError::Status(Status::cancelled(
                "btrfs receive validation cancelled",
            )));
        }
        if std::time::Instant::now() >= deadline {
            return Err(PrepareError::Status(Status::deadline_exceeded(
                "btrfs receive validation timed out",
            )));
        }
        Ok(())
    };
    check_budget()?;
    if let Some(max_len) = max_bytes {
        let actual_len = stream
            .metadata()
            .map_err(|err| PrepareError::Status(error(err)))?
            .len();
        if actual_len > max_len {
            return Err(PrepareError::Status(Status::failed_precondition(format!(
                "staged btrfs send stream grew from admitted {max_len} bytes to {actual_len} bytes"
            ))));
        }
    }
    stream
        .seek(std::io::SeekFrom::Start(offset))
        .map_err(|err| PrepareError::Status(error(err)))?;
    let mut framing = SendStreamFraming::expecting_parent(parent);
    let mut buffer = [0_u8; 128 * 1024];
    let mut initial_buf = Vec::new();
    let mut first_cmd_end: Option<usize> = None;
    let mut checked_initial_subvol = false;
    loop {
        check_budget()?;
        let count = stream
            .read(&mut buffer)
            .map_err(|err| PrepareError::Status(error(err)))?;
        if count == 0 {
            break;
        }
        let data = buffer
            .get(..count)
            .ok_or_else(|| PrepareError::Status(error("invalid read length")))?;
        framing.feed(data).map_err(PrepareError::Framing)?;
        if !checked_initial_subvol {
            let need = first_cmd_end
                .map(|end| end.saturating_sub(initial_buf.len()))
                .unwrap_or(data.len());
            let take = data.len().min(need);
            if let Some(prefix) = data.get(..take) {
                initial_buf.extend_from_slice(prefix);
            }
            if first_cmd_end.is_none()
                && let Some(&[l0, l1, l2, l3]) =
                    initial_buf.get(STREAM_HEADER_LEN..STREAM_HEADER_LEN + 4)
            {
                let payload_len = usize::try_from(u32::from_le_bytes([l0, l1, l2, l3]))
                    .map_err(|_| PrepareError::Status(error("command length overflow")))?;
                let end = STREAM_HEADER_LEN + COMMAND_HEADER_LEN + payload_len;
                first_cmd_end = Some(end);
                // If `data` carried more bytes than the first command, trim to
                // the first command boundary so `validate_initial_stream_subvolume`
                // inspects only the complete first command.
                if initial_buf.len() > end {
                    initial_buf.truncate(end);
                }
            }
            if let Some(end) = first_cmd_end
                && let Some(first_cmd_bytes) = initial_buf.get(..end)
            {
                crate::service::btrfs_delegation::validate_initial_stream_subvolume(
                    first_cmd_bytes,
                )
                .map_err(|status| {
                    PrepareError::Rejected(
                        status,
                        crate::metrics::node_manager::BtrfsSendStreamRejection::Subvolume,
                    )
                })?;
                initial_buf.clear();
                checked_initial_subvol = true;
            }
        }
    }
    framing.finish().map_err(PrepareError::Framing)?;
    if !checked_initial_subvol {
        return Err(PrepareError::Rejected(
            Status::invalid_argument("btrfs send stream missing initial subvolume command"),
            crate::metrics::node_manager::BtrfsSendStreamRejection::Truncated,
        ));
    }
    stream
        .seek(std::io::SeekFrom::Start(offset))
        .map_err(|err| PrepareError::Status(error(err)))?;
    Ok(())
}

/// The receiver consumes the same private inode that passed validation. An
/// open source fd alone is insufficient: cache peers can still write that inode.
struct ValidatedStream(File);

impl ValidatedStream {
    #[cfg(target_os = "linux")]
    fn prepare(
        directory: &File,
        mut source: &File,
        parent: Option<uuid::Uuid>,
        max_bytes: Option<u64>,
        cancel: Option<&CancellationToken>,
        deadline: std::time::Instant,
    ) -> Result<Self, PrepareError> {
        use std::io::Seek;

        use nix::fcntl::{OFlag, openat};
        use nix::sys::stat::Mode;

        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(PrepareError::Status(Status::cancelled(
                "btrfs receive validation cancelled",
            )));
        }
        if std::time::Instant::now() >= deadline {
            return Err(PrepareError::Status(Status::deadline_exceeded(
                "btrfs receive validation timed out",
            )));
        }
        if !source
            .metadata()
            .map_err(|err| PrepareError::Status(error(err)))?
            .is_file()
        {
            return Err(PrepareError::Status(Status::invalid_argument(
                "btrfs send input must be a regular file",
            )));
        }
        // No directory entry, even temporarily: a peer with write access to
        // the staging directory cannot replace or open this root-owned inode.
        // Closing it on success, rejection, cancellation or restart reclaims it.
        let mut stream = File::from(
            openat(
                directory,
                ".",
                OFlag::O_TMPFILE | OFlag::O_RDWR | OFlag::O_CLOEXEC,
                Mode::S_IRUSR | Mode::S_IWUSR,
            )
            .map_err(|err| PrepareError::Status(error(err)))?,
        );
        pplx_space_reflink::preserve_nocow(source, &stream)
            .map_err(|err| PrepareError::Status(error(err)))?;
        // Both files live on the cache btrfs filesystem. Do not silently turn
        // failure into a potentially unbounded byte copy under the mutation lock.
        rustix::fs::ioctl_ficlone(&stream, source)
            .map_err(|err| PrepareError::Status(error(err)))?;
        // Recovery seeks past an interrupted send. Validate and receive that
        // same suffix of the private inode, never the discarded prefix.
        let offset = source
            .stream_position()
            .map_err(|err| PrepareError::Status(error(err)))?;
        validate_stream_from(&mut stream, offset, parent, max_bytes, cancel, deadline)?;
        Ok(Self(stream))
    }

    #[cfg(not(target_os = "linux"))]
    fn prepare(
        _directory: &File,
        _source: &File,
        _parent: Option<uuid::Uuid>,
        _max_bytes: Option<u64>,
        _cancel: Option<&CancellationToken>,
        _deadline: std::time::Instant,
    ) -> Result<Self, PrepareError> {
        Err(PrepareError::Status(error("btrfs receive requires Linux")))
    }
}

/// The CLI realpaths its destination and reopens descendants while receiving;
/// passing /proc/self/fd alone would silently lose the pinned identity. Give
/// this child a private bind of the pinned directory, then let receive chroot
/// into it. The filesystem-root fd opened by -m still allows incremental
/// receive to find the template outside that destination. The fd-based mount
/// API requires Linux 5.2 or later; there is no pathname-based fallback.
#[cfg(target_os = "linux")]
fn configure_receiver(
    command: &mut std::process::Command,
    directory: &File,
) -> std::io::Result<()> {
    command.args([
        "receive",
        "-e",
        "--chroot",
        "-m",
        "/space/cache",
        "--",
        "/tmp",
    ]);
    attach_destination_at_tmp(command, directory)
}

/// Run `command` in its own mount namespace with `directory` bound at `/tmp`.
///
/// The namespace's other mounts are slaves of node-manager's: an unmount in
/// node-manager propagates in, so a receive that started while an encrypted
/// volume was mounted can't keep that volume busy after its release. This
/// relies on node-manager's `/space/cache` being a shared (Bidirectional)
/// mount; under a private parent the copy would stay. Nothing mounted here
/// propagates out, and `/tmp` is private.
#[cfg(target_os = "linux")]
fn attach_destination_at_tmp(
    command: &mut std::process::Command,
    directory: &File,
) -> std::io::Result<()> {
    use std::ffi::CStr;
    use std::os::unix::process::CommandExt;

    use nix::mount::{MsFlags, mount};
    use nix::sched::{CloneFlags, unshare};

    // Clone before unshare: legacy bind mounting an fd from the old mount
    // namespace is rejected by the kernel. A detached mount can be moved
    // into the child's namespace without re-resolving any cache pathname.
    use rustix::mount::{MoveMountFlags, OpenTreeFlags, move_mount, open_tree};
    let tree = open_tree(
        directory,
        c"",
        OpenTreeFlags::OPEN_TREE_CLONE
            | OpenTreeFlags::OPEN_TREE_CLOEXEC
            | OpenTreeFlags::AT_EMPTY_PATH,
    )?;
    // The hook performs only namespace/mount syscalls on preallocated
    // C strings. The captured detached tree remains owned until exec; the
    // attached mount owns the directory thereafter. Slave propagation keeps
    // the /tmp mount child-local, including on Kubernetes hosts, while host
    // unmounts still reach this namespace.
    let attach = move || {
        unshare(CloneFlags::CLONE_NEWNS)?;
        mount(
            None::<&CStr>,
            c"/",
            None::<&CStr>,
            MsFlags::MS_REC | MsFlags::MS_SLAVE,
            None::<&CStr>,
        )?;
        move_mount(
            &tree,
            c"",
            rustix::fs::CWD,
            c"/tmp",
            MoveMountFlags::MOVE_MOUNT_F_EMPTY_PATH,
        )?;
        // open_tree can clone a shared source mount. Detach that peer group
        // too, rather than only privatizing the namespace's previous mounts.
        mount(
            None::<&CStr>,
            c"/tmp",
            None::<&CStr>,
            MsFlags::MS_PRIVATE,
            None::<&CStr>,
        )?;
        Ok(())
    };
    // SAFETY: attach uses only async-signal-safe namespace/mount syscalls.
    unsafe {
        command.pre_exec(attach);
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn configure_receiver(
    _command: &mut std::process::Command,
    _directory: &File,
) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
