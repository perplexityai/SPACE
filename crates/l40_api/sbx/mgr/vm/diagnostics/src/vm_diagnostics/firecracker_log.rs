//! Firecracker's log file, written with `--show-level`:
//! `<time> [<instance>:<thread>:<LEVEL>] <message>`.
//!
//! Only ERROR lines are re-logged. Firecracker warns on every snapshot restore,
//! so WARN lines stay in the file, where the watchdog's failure-time tail of it
//! still reads them. One ERROR is expected and logged at DEBUG instead: the
//! "Device not found" answer to `GET /balloon` on a VM without a balloon
//! device, which node-manager probes before every snapshot pause. Firecracker
//! gives missing drives and network interfaces the same message, so it is
//! expected only when the API request before it, which Firecracker logs at
//! INFO, was that read. A panic is one ERROR whose text spans several lines:
//! its location, then its message on lines without a header, which are
//! re-logged with it, or on their own when a later poll reads them.
//!
//! Reading a regular file never affects the VMM; each poll reads at most
//! [`MAX_READ_BYTES`]. Polls block: they run on the shared log poll's blocking
//! job, never on the runtime.
//!
//! That one job reads every VM's log, and the jail is the sandbox's to write,
//! so the shared poll reads only regular files. The path is opened without
//! blocking and without following a final symlink (Firecracker creates the
//! file itself), and anything that is not a regular file is skipped for that
//! poll: a FIFO or device there cannot hold up the other VMs' logs.

use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::PathBuf;
use std::time::SystemTime;

use crate::metrics::sandbox::vm::{VmDiagnosticLevel, VmDiagnosticOutcome, VmDiagnosticSource};

use super::{LogBudget, sanitized, truncated};

const MAX_READ_BYTES: u64 = 64 * 1024;
/// A partial line longer than this is not Firecracker's and is dropped, except
/// that a panic's message keeps its start.
const MAX_LINE_BYTES: usize = 8 * 1024;
const MAX_MESSAGE_BYTES: usize = 512;
/// How Firecracker's INFO line for each API request it receives starts.
const API_REQUEST_PREFIX: &str = "The API server received a ";
const BALLOON_READ: &str = "Get request on \"/balloon\".";
/// Firecracker's ERROR for a request on a device the running VM does not have.
const DEVICE_NOT_FOUND: &str = "Received Error. Status code: 400 Bad Request. Message: Internal VMM error: Failed perform action on device: Device not found";
/// How the ERROR line Firecracker's panic hook writes starts.
const PANIC_PREFIX: &str = "Firecracker panicked at ";

/// Bytes one poll read from a log, not yet accepted.
pub(super) struct LogRead {
    file: FileId,
    start: u64,
    /// The file was replaced, or was shorter than what was read of it, so the
    /// read restarted at 0.
    restarted: bool,
    chunk: Vec<u8>,
}

/// Device and inode.
type FileId = (u64, u64);

pub(super) struct LogTail {
    path: PathBuf,
    readers_started_at: SystemTime,
    /// The file last read and where its next read starts; `None` until a file
    /// is first seen.
    position: Option<(FileId, u64)>,
    partial: Vec<u8>,
    /// The rest of the current line is dropped: it passed [`MAX_LINE_BYTES`].
    skipping_line: bool,
    /// The last API request the log shows is `GET /balloon`.
    after_balloon_read: bool,
    /// The panic the log's last line with a header reports.
    panic: Option<Panic>,
}

/// A panic whose message may still be read. All of it that is re-logged fits
/// in [`MAX_MESSAGE_BYTES`], however many polls read it.
struct Panic {
    /// Read but not yet re-logged; sanitized, which can lengthen it.
    unlogged: String,
    /// How much more of the panic may be read into `unlogged`.
    remaining: usize,
}

impl Panic {
    fn new(first_line: &str) -> Self {
        let mut panic = Self {
            unlogged: String::new(),
            remaining: MAX_MESSAGE_BYTES,
        };
        panic.push(first_line);
        panic
    }

    fn push_line(&mut self, line: &str) {
        let line = line.trim();
        if line.is_empty() {
            return;
        }
        if !self.unlogged.is_empty() {
            self.push(" ");
        }
        self.push(line);
    }

    fn push(&mut self, text: &str) {
        // Sanitizing never shortens text, so nothing past `remaining` can fit.
        let head = truncated(text, self.remaining);
        let clean = sanitized(head, usize::MAX);
        let kept = truncated(&clean, self.remaining);
        self.unlogged.push_str(kept);
        // Nothing may follow a cut, even where it left a few bytes unused.
        self.remaining = if head.len() < text.len() || kept.len() < clean.len() {
            0
        } else {
            self.remaining - kept.len()
        };
    }
}

impl LogTail {
    pub(super) fn new(path: PathBuf, readers_started_at: SystemTime) -> Self {
        Self {
            path,
            readers_started_at,
            position: None,
            partial: Vec::new(),
            skipping_line: false,
            after_balloon_read: false,
            panic: None,
        }
    }

    /// Read what is new in the log, changing nothing: the read is applied by
    /// [`Self::accept_read`]. `None` when there is no regular file to read.
    pub(super) fn read(&self) -> Option<LogRead> {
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
        let file_id = (metadata.dev(), metadata.ino());
        let (start, restarted) = match self.position {
            Some((last, offset)) if last == file_id && offset <= len => (offset, false),
            // Another file, or shorter than what was read: a rebuilt jail's.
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
            file: file_id,
            start,
            restarted,
            chunk,
        })
    }

    /// Advance past `read` and re-log its complete lines.
    pub(super) fn accept_read(&mut self, read: LogRead, sandbox_id: &str, budget: &mut LogBudget) {
        self.accept(read, sandbox_id, &mut |message| {
            forward_error(sandbox_id, message, budget)
        });
    }

    /// `forward` re-logs one message and returns whether the rate limit let it
    /// through.
    fn accept(&mut self, read: LogRead, sandbox_id: &str, forward: &mut impl FnMut(&str) -> bool) {
        if read.restarted {
            self.partial.clear();
            self.skipping_line = false;
            self.after_balloon_read = false;
            self.panic = None;
        }
        self.position = Some((read.file, read.start + read.chunk.len() as u64));

        let mut bytes = read.chunk.as_slice();
        while let Some(newline) = bytes.iter().position(|byte| *byte == b'\n') {
            let (head, rest) = bytes.split_at(newline);
            bytes = rest.get(1..).unwrap_or_default();
            if std::mem::take(&mut self.skipping_line) {
                continue;
            }
            self.partial.extend_from_slice(head);
            let line = std::mem::take(&mut self.partial);
            self.forward_line(sandbox_id, &String::from_utf8_lossy(&line), forward);
        }
        if !self.skipping_line {
            self.partial.extend_from_slice(bytes);
        }
        if self.partial.len() > MAX_LINE_BYTES {
            self.skipping_line = true;
            let line = std::mem::take(&mut self.partial);
            let line = String::from_utf8_lossy(&line);
            if level_and_message(&line).is_some() {
                self.forward_panic(forward);
                self.panic = None;
            } else if let Some(panic) = &mut self.panic {
                panic.push_line(&line);
            }
        }
        // Not held for the rest of its message: the sandbox can be detached
        // before another poll.
        self.forward_panic(forward);
    }

    fn forward_panic(&mut self, forward: &mut impl FnMut(&str) -> bool) {
        if let Some(panic) = &mut self.panic
            && !panic.unlogged.is_empty()
            && !forward(&std::mem::take(&mut panic.unlogged))
        {
            // The rest would be a message without its panic.
            self.panic = None;
        }
    }

    fn forward_line(
        &mut self,
        sandbox_id: &str,
        line: &str,
        forward: &mut impl FnMut(&str) -> bool,
    ) {
        let Some((level, message)) = level_and_message(line) else {
            if let Some(panic) = &mut self.panic {
                panic.push_line(line);
            }
            return;
        };
        self.forward_panic(forward);
        self.panic = None;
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
        if message.starts_with(PANIC_PREFIX) {
            self.panic = Some(Panic::new(message));
            return;
        }
        forward(message);
    }
}

fn created_since(metadata: &std::fs::Metadata, instant: SystemTime) -> bool {
    metadata
        .created()
        .or_else(|_| metadata.modified())
        .is_ok_and(|created| created >= instant)
}

/// Whether the rate limit let `message` through.
fn forward_error(sandbox_id: &str, message: &str, budget: &mut LogBudget) -> bool {
    let Some(suppressed) = budget.admit() else {
        crate::metrics::sandbox::vm::vm_diagnostics(
            VmDiagnosticSource::Firecracker,
            VmDiagnosticLevel::Error,
            VmDiagnosticOutcome::RateLimited,
            1,
        );
        return false;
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
    true
}

/// The level and message of a line; `None` for a line that does not start with
/// Firecracker's `<timestamp> [<instance>:<thread>:<level>] ` header, whatever
/// brackets it holds: a panic's message can hold its own.
fn level_and_message(line: &str) -> Option<(&str, &str)> {
    let (timestamp, header_and_message) = line.split_once(" [")?;
    let (header, message) = header_and_message.split_once("] ")?;
    let (origin, level) = header.rsplit_once(':')?;
    (is_timestamp(timestamp)
        && origin.contains(':')
        && matches!(level, "ERROR" | "WARN" | "INFO" | "DEBUG" | "TRACE"))
    .then(|| (level, message.trim_end()))
}

/// Whether `text` is `<date>T<time>`, with any fraction of a second.
fn is_timestamp(text: &str) -> bool {
    const SHAPE: &[u8] = b"0000-00-00T00:00:00";
    let Some((seconds, fraction)) = text.as_bytes().split_at_checked(SHAPE.len()) else {
        return false;
    };
    seconds.iter().zip(SHAPE).all(|(byte, shape)| match shape {
        b'0' => byte.is_ascii_digit(),
        _ => byte == shape,
    }) && fraction
        .iter()
        .all(|byte| *byte == b'.' || byte.is_ascii_digit())
}

#[cfg(test)]
mod tests;
