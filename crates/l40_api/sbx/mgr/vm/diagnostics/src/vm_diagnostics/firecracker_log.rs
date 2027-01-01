//! Firecracker's log file, written with `--show-level`:
//! `<time> [<instance>:<thread>:<LEVEL>] <message>`.
//!
//! Only ERROR lines are re-logged. Firecracker warns on every snapshot restore,
//! so WARN lines stay in the diagnostic tail. One ERROR is expected and
//! logged at DEBUG instead: the "Device not found" answer to `GET /balloon`
//! on a VM without a balloon
//! device, which node-manager probes before every snapshot pause. Firecracker
//! gives missing drives and network interfaces the same message, so it is
//! expected only when the API request before it, which Firecracker logs at
//! INFO, was that read. Reading a regular file never affects the VMM; each poll
//! reads at most [`MAX_READ_BYTES`]. Polls block: they run on the shared log
//! poll's blocking job, never on the runtime.
//!
//! That one job reads every VM's log, and the jail is the sandbox's to write,
//! so both opens are nonblocking and reject final symlinks. Only the dedicated
//! pipe path accepts a FIFO. Pin it at attach so a late poll cannot consume
//! the next VM's bytes after the jail has been replaced.

use std::collections::VecDeque;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{FileTypeExt as _, OpenOptionsExt as _};
use std::path::PathBuf;
use std::time::SystemTime;

use crate::metrics::sandbox::vm::{VmDiagnosticLevel, VmDiagnosticOutcome, VmDiagnosticSource};

use super::{LogBudget, sanitized};

const MAX_READ_BYTES: u64 = 64 * 1024;
/// A partial line longer than this is not Firecracker's and is dropped.
const MAX_LINE_BYTES: usize = 8 * 1024;
const MAX_MESSAGE_BYTES: usize = 512;
/// How Firecracker's INFO line for each API request it receives starts.
const API_REQUEST_PREFIX: &str = "The API server received a ";
const BALLOON_READ: &str = "Get request on \"/balloon\".";
/// Firecracker's ERROR for a request on a device the running VM does not have.
const DEVICE_NOT_FOUND: &str = "Received Error. Status code: 400 Bad Request. Message: Internal VMM error: Failed perform action on device: Device not found";

/// Bytes one poll read from a log, not yet accepted.
pub(super) struct LogRead {
    start: u64,
    /// The file was shorter than what was read of it, so the read restarted at 0.
    restarted: bool,
    chunk: Vec<u8>,
}

pub(super) struct LogTail {
    path: PathBuf,
    pipe: Option<(std::fs::File, VecDeque<u8>)>,
    /// Whether lines are Firecracker's own, to re-log.
    parsed: bool,
    readers_started_at: SystemTime,
    /// Where the next read starts; `None` until the file is first seen.
    offset: Option<u64>,
    partial: Vec<u8>,
    /// The last API request the log shows is `GET /balloon`.
    after_balloon_read: bool,
}

impl LogTail {
    pub(super) fn new(path: PathBuf, readers_started_at: SystemTime) -> Self {
        Self {
            path,
            pipe: None,
            parsed: true,
            readers_started_at,
            offset: None,
            partial: Vec::new(),
            after_balloon_read: false,
        }
    }

    /// Firecracker's log FIFO, whose lines are re-logged.
    pub(super) fn firecracker_pipe(path: PathBuf, readers_started_at: SystemTime) -> Option<Self> {
        Self::pipe(path, readers_started_at, true)
    }

    /// Cloud Hypervisor's output FIFO. Guest serial output shares it, so its
    /// bytes are kept for watchdog reports but never re-logged.
    pub(super) fn unparsed_pipe(path: PathBuf, readers_started_at: SystemTime) -> Option<Self> {
        Self::pipe(path, readers_started_at, false)
    }

    /// Pinned once opened. A failure is logged and registers nothing, so the
    /// next attach of the same process retries.
    fn pipe(path: PathBuf, readers_started_at: SystemTime, parsed: bool) -> Option<Self> {
        let Some(pipe) = open_pipe(&path) else {
            tracing::warn!(path = %path.display(), "could not open the VMM output pipe");
            return None;
        };
        Some(Self {
            pipe: Some((pipe, VecDeque::new())),
            parsed,
            ..Self::new(path, readers_started_at)
        })
    }

    pub(super) fn pipe_tail(&self) -> Option<super::PipeTail> {
        let (_, bytes) = self.pipe.as_ref()?;
        let bytes = bytes.iter().copied().collect();
        Some(if self.parsed {
            super::PipeTail::Firecracker(bytes)
        } else {
            super::PipeTail::GuestWritable(bytes)
        })
    }

    /// A FIFO read consumes bytes. Only the attached registration may keep them.
    pub(super) fn read(&self) -> Option<LogRead> {
        if let Some((file, _)) = &self.pipe {
            let mut chunk = Vec::new();
            // A nonblocking read may return WouldBlock *after* draining data.
            if let Err(error) = file.take(MAX_READ_BYTES).read_to_end(&mut chunk)
                && error.kind() != std::io::ErrorKind::WouldBlock
            {
                return None;
            }
            return (!chunk.is_empty()).then_some(LogRead {
                start: 0,
                restarted: false,
                chunk,
            });
        }
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
            .open(&self.path)
            .ok()?;
        let metadata = file.metadata().ok()?;
        if !metadata.is_file() {
            return None;
        }
        let len = metadata.len();
        let (start, restarted) = match self.offset {
            Some(offset) if offset <= len => (offset, false),
            // Shorter than what was read: a new file in a rebuilt jail.
            Some(_) => (0, true),
            None if created_since(&metadata, self.readers_started_at) => (0, false),
            // A log from before this process: its lines were already handled.
            None => (len, false),
        };
        let mut chunk = Vec::new();
        if start < len && file.seek(SeekFrom::Start(start)).is_ok() {
            // A failed read leaves nothing to accept; the next poll retries.
            if (&mut file)
                .take(MAX_READ_BYTES)
                .read_to_end(&mut chunk)
                .is_err()
            {
                chunk.clear();
            }
        }
        Some(LogRead {
            start,
            restarted,
            chunk,
        })
    }

    /// Advance past `read` and re-log its complete lines.
    pub(super) fn accept_read(&mut self, read: LogRead, sandbox_id: &str, budget: &mut LogBudget) {
        if read.restarted {
            self.partial.clear();
            self.after_balloon_read = false;
        }
        if let Some((_, bytes)) = &mut self.pipe {
            let excess = (bytes.len() + read.chunk.len()).saturating_sub(MAX_READ_BYTES as usize);
            bytes.drain(..excess);
            bytes.extend(&read.chunk);
        } else {
            self.offset = Some(read.start + read.chunk.len() as u64);
        }
        if self.parsed {
            self.accept(sandbox_id, &read.chunk, budget);
        }
    }

    fn accept(&mut self, sandbox_id: &str, mut bytes: &[u8], budget: &mut LogBudget) {
        while let Some(newline) = bytes.iter().position(|byte| *byte == b'\n') {
            let (head, rest) = bytes.split_at(newline);
            bytes = rest.get(1..).unwrap_or_default();
            self.partial.extend_from_slice(head);
            let line = std::mem::take(&mut self.partial);
            self.forward_line(sandbox_id, &String::from_utf8_lossy(&line), budget);
        }
        self.partial.extend_from_slice(bytes);
        if self.partial.len() > MAX_LINE_BYTES {
            self.partial.clear();
        }
    }

    fn forward_line(&mut self, sandbox_id: &str, line: &str, budget: &mut LogBudget) {
        let Some((level, message)) = level_and_message(line) else {
            return;
        };
        if level == "INFO"
            && let Some(request) = message.strip_prefix(API_REQUEST_PREFIX)
        {
            self.after_balloon_read = request == BALLOON_READ;
            return;
        }
        if level != "ERROR" {
            return;
        }
        if self.after_balloon_read && message == DEVICE_NOT_FOUND {
            tracing::debug!(sandbox_id, "firecracker reports no balloon device");
            return;
        }
        forward_error(sandbox_id, message, budget);
    }
}

/// Open a jail FIFO for reading without waiting for a writer. The sandbox can
/// replace both its name and its directory, so neither may be a symlink.
pub(super) fn open_pipe(path: &std::path::Path) -> Option<std::fs::File> {
    use nix::fcntl::{OFlag, open, openat};
    use nix::sys::stat::Mode;
    let pinned = OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let directory = open(path.parent()?, OFlag::O_DIRECTORY | pinned, Mode::empty()).ok()?;
    let name = path.file_name()?;
    openat(&directory, name, OFlag::O_NONBLOCK | pinned, Mode::empty())
        .ok()
        .map(std::fs::File::from)
        .filter(|file| file.metadata().is_ok_and(|meta| meta.file_type().is_fifo()))
}

fn created_since(metadata: &std::fs::Metadata, instant: SystemTime) -> bool {
    metadata
        .created()
        .or_else(|_| metadata.modified())
        .is_ok_and(|created| created >= instant)
}

fn forward_error(sandbox_id: &str, message: &str, budget: &mut LogBudget) {
    let Some(suppressed) = budget.admit() else {
        crate::metrics::sandbox::vm::vm_diagnostics(
            VmDiagnosticSource::Firecracker,
            VmDiagnosticLevel::Error,
            VmDiagnosticOutcome::RateLimited,
            1,
        );
        return;
    };
    crate::metrics::sandbox::vm::vm_diagnostics(
        VmDiagnosticSource::Firecracker,
        VmDiagnosticLevel::Error,
        VmDiagnosticOutcome::Logged,
        1,
    );
    let message = sanitized(message, MAX_MESSAGE_BYTES);
    tracing::error!(
        sandbox_id,
        firecracker_message = message.as_str(),
        suppressed_since_last = suppressed,
        "firecracker error"
    );
}

/// The level and message of a line; `None` for a line without the header.
fn level_and_message(line: &str) -> Option<(&str, &str)> {
    let (_, header_and_message) = line.split_once(" [")?;
    let (header, message) = header_and_message.split_once("] ")?;
    Some((header.rsplit(':').next()?, message.trim_end()))
}
