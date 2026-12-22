//! Protocol v1 framing of btrfs send streams, for senders and receivers.
//!
//! `BTRFS_IOC_SEND` writes into a pipe that a reader drains. When the
//! pipe is full, a signal, stop or cgroup freeze on the sending thread makes
//! `pipe_write` return `-ERESTARTSYS`; the ioctl passes it up and the kernel
//! restarts the whole send. The restarted send appends a new stream after the
//! partial output and still reports success, so the reader would store a
//! stream that `btrfs receive` rejects with "crc32 mismatch in command".
//!
//! Each command carries the kernel's CRC-32C (seed 0, no final xor) over its
//! header, with the CRC field zeroed, and its payload. Verifying it here, and
//! requiring exactly one stream that ends with `END`, turns a restarted send
//! into a failed transfer that can be retried from the start.
//!
//! A sender must use flags=0 and version=0 (v1). A receiver must check command
//! numbers as well as the version: btrfs receive dispatches ENCODED_WRITE even
//! in a v1-labelled stream. This gate excludes userspace decompression.
//!
//! A SPACE send carries one subvolume of regular files and clones only from
//! its parent or itself. The gate requires the stream to start with its one
//! `SUBVOL` or `SNAPSHOT`, reads that command's and each `CLONE`'s attributes
//! strictly, refuses commands that create other file types, and refuses a
//! `CLONE` with any source other than the parent or own UUID the first command
//! names, or with a path that leaves its source subvolume. A receiver prepared
//! for a parent also requires the stream to name that parent
//! ([`SendStreamFraming::expecting_parent`]). The gate does not authenticate
//! streams or validate destination paths.

const MAGIC: &[u8; 13] = b"btrfs-stream\0";
/// `BTRFS_SEND_C_END`.
const END_COMMAND: u16 = 21;
/// Far above the kernel's per-command buffer for either protocol version.
const MAX_COMMAND_LEN: u32 = 1 << 20;

const CRC32C_RAW: crc::Algorithm<u32> = crc::Algorithm {
    width: 32,
    poly: 0x1edc_6f41,
    init: 0,
    refin: true,
    refout: true,
    xorout: 0,
    check: 0x58e3_fa20,
    residue: 0,
};
static CRC32C: crc::Crc<u32, crc::Table<16>> = crc::Crc::<u32, crc::Table<16>>::new(&CRC32C_RAW);

type Digest = crc::Digest<'static, u32, crc::Table<16>>;

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum FramingError {
    #[error("send stream does not start with the btrfs-stream header")]
    BadMagic,
    #[error("send stream version {0} is not supported")]
    Version(u32),
    #[error("send command {cmd} at offset {offset} is not a protocol v1 command")]
    Command { offset: u64, cmd: u16 },
    #[error("send command at offset {offset} declares {len} payload bytes")]
    CommandTooLarge { offset: u64, len: u32 },
    #[error("send command {cmd} at offset {offset} fails its CRC")]
    Crc { offset: u64, cmd: u16 },
    #[error("send stream continues past its END command at offset {offset}")]
    DataAfterEnd { offset: u64 },
    #[error("send stream ended before its END command, inside the item at offset {offset}")]
    Truncated { offset: u64 },
    #[error("send command {cmd} at offset {offset} creates a special file")]
    SpecialFile { offset: u64, cmd: u16 },
    #[error(
        "send command at offset {offset} clones from a subvolume other than the stream's parent or itself"
    )]
    CloneSource { offset: u64 },
    #[error("send command at offset {offset} clones from a path outside its source subvolume")]
    ClonePath { offset: u64 },
    #[error("send command {cmd} at offset {offset} carries a malformed or repeated attribute")]
    Attributes { offset: u64, cmd: u16 },
    #[error(
        "send command {cmd} at offset {offset} is not the stream's one initial SUBVOL or SNAPSHOT"
    )]
    Subvolume { offset: u64, cmd: u16 },
    #[error(
        "send stream at offset {offset} names a parent other than the one its receive was prepared for"
    )]
    Parent { offset: u64 },
}

enum State {
    StreamHeader([u8; 17], usize),
    CommandHeader([u8; 10], usize),
    Payload {
        cmd: u16,
        stored: u32,
        remaining: u32,
        digest: Digest,
        /// The first command's and each `CLONE`'s payload, read once complete.
        payload: Option<Vec<u8>>,
    },
    Ended,
}

/// Incremental checker over the bytes of one send stream, in order.
pub struct SendStreamFraming {
    state: State,
    /// Stream offset where the item being read began.
    item_offset: u64,
    offset: u64,
    /// The parent the first command names (`CLONE_UUID` on `SNAPSHOT`): a
    /// `CLONE` may read from it.
    parent: Option<[u8; 16]>,
    /// The subvolume's own UUID from the first command (`BTRFS_SEND_A_UUID`):
    /// `btrfs receive` matches `CLONE_UUID` against it before searching other
    /// subvolumes and resolves the clone path inside the destination subvolume.
    own: Option<[u8; 16]>,
    /// What the first command must name, when the receiver prepared for a
    /// parent: `Some(None)` a full stream, `Some(Some(_))` that parent.
    expected: Option<Option<[u8; 16]>>,
}

/// Move bytes from `data` into `header` until it is full. Returns whether it is.
fn fill(header: &mut [u8], filled: &mut usize, data: &mut &[u8], offset: &mut u64) -> bool {
    while let Some(slot) = header.get_mut(*filled) {
        let Some((&byte, rest)) = data.split_first() else {
            return false;
        };
        *slot = byte;
        *filled += 1;
        *data = rest;
        *offset += 1;
    }
    true
}

impl SendStreamFraming {
    #[expect(
        clippy::new_without_default,
        reason = "a checker belongs to one stream and is made where that stream starts"
    )]
    pub fn new() -> Self {
        Self {
            state: State::StreamHeader([0; 17], 0),
            item_offset: 0,
            offset: 0,
            parent: None,
            own: None,
            expected: None,
        }
    }

    /// A checker for a stream that must name `parent` in its first command:
    /// `Some` the parent of an incremental stream, `None` a full stream.
    pub fn expecting_parent(parent: Option<uuid::Uuid>) -> Self {
        Self {
            expected: Some(parent.map(uuid::Uuid::into_bytes)),
            ..Self::new()
        }
    }

    pub fn feed(&mut self, mut data: &[u8]) -> Result<(), FramingError> {
        while !data.is_empty() {
            match &mut self.state {
                State::StreamHeader(header, filled) => {
                    if !fill(header, filled, &mut data, &mut self.offset) {
                        continue;
                    }
                    if !header.starts_with(MAGIC) {
                        return Err(FramingError::BadMagic);
                    }
                    let [.., v0, v1, v2, v3] = *header;
                    let version = u32::from_le_bytes([v0, v1, v2, v3]);
                    if version != 1 {
                        return Err(FramingError::Version(version));
                    }
                    self.start_command();
                }
                State::CommandHeader(header, filled) => {
                    if !fill(header, filled, &mut data, &mut self.offset) {
                        continue;
                    }
                    let [l0, l1, l2, l3, c0, c1, s0, s1, s2, s3] = *header;
                    let cmd = u16::from_le_bytes([c0, c1]);
                    if !(1..=22).contains(&cmd) {
                        return Err(FramingError::Command {
                            offset: self.item_offset,
                            cmd,
                        });
                    }
                    let len = u32::from_le_bytes([l0, l1, l2, l3]);
                    if len > MAX_COMMAND_LEN {
                        return Err(FramingError::CommandTooLarge {
                            offset: self.item_offset,
                            len,
                        });
                    }
                    let mut digest = CRC32C.digest();
                    digest.update(&[l0, l1, l2, l3, c0, c1, 0, 0, 0, 0]);
                    let kept = cmd == CLONE_COMMAND || !self.passed_first_command();
                    self.state = State::Payload {
                        cmd,
                        stored: u32::from_le_bytes([s0, s1, s2, s3]),
                        remaining: len,
                        digest,
                        payload: kept.then(Vec::new),
                    };
                    if len == 0 {
                        self.finish_command()?;
                    }
                }
                State::Payload {
                    remaining,
                    digest,
                    payload,
                    ..
                } => {
                    let take = data
                        .len()
                        .min(usize::try_from(*remaining).unwrap_or(usize::MAX));
                    let (now, rest) = data.split_at_checked(take).unwrap_or((data, &[]));
                    digest.update(now);
                    if let Some(payload) = payload {
                        payload.extend_from_slice(now);
                    }
                    *remaining =
                        remaining.saturating_sub(u32::try_from(now.len()).unwrap_or(u32::MAX));
                    self.offset += u64::try_from(now.len()).unwrap_or(u64::MAX);
                    data = rest;
                    if *remaining == 0 {
                        self.finish_command()?;
                    }
                }
                State::Ended => {
                    return Err(FramingError::DataAfterEnd {
                        offset: self.offset,
                    });
                }
            }
        }
        Ok(())
    }

    /// The stream ended: accept it only after its END command.
    pub fn finish(&self) -> Result<(), FramingError> {
        match self.state {
            State::Ended => Ok(()),
            _ => Err(FramingError::Truncated {
                offset: self.item_offset,
            }),
        }
    }

    /// Whether the stream's first command passed its CRC.
    fn passed_first_command(&self) -> bool {
        self.item_offset > STREAM_HEADER as u64
    }

    fn start_command(&mut self) {
        self.item_offset = self.offset;
        self.state = State::CommandHeader([0; 10], 0);
    }

    fn finish_command(&mut self) -> Result<(), FramingError> {
        let State::Payload {
            cmd,
            stored,
            digest,
            payload,
            ..
        } = std::mem::replace(&mut self.state, State::Ended)
        else {
            return Ok(());
        };
        if digest.finalize() != stored {
            return Err(FramingError::Crc {
                offset: self.item_offset,
                cmd,
            });
        }
        self.admit(cmd, payload.as_deref().unwrap_or_default())?;
        if cmd == END_COMMAND {
            self.item_offset = self.offset;
        } else {
            self.start_command();
        }
        Ok(())
    }

    /// Refuse what a SPACE send never produces (module docs). `btrfs receive`
    /// starts another subvolume at a later `SUBVOL` or `SNAPSHOT`, and takes
    /// the last of a repeated attribute, so the gate allows neither.
    fn admit(&mut self, cmd: u16, payload: &[u8]) -> Result<(), FramingError> {
        let offset = self.item_offset;
        let first = !self.passed_first_command();
        match cmd {
            SUBVOL_COMMAND | SNAPSHOT_COMMAND if first => {
                let attributes =
                    attributes(payload).ok_or(FramingError::Attributes { offset, cmd })?;
                let own = match attribute(&attributes, UUID_ATTR) {
                    Some(value) => Some(
                        <[u8; 16]>::try_from(value)
                            .map_err(|_| FramingError::Attributes { offset, cmd })?,
                    ),
                    None => None,
                };
                let parent = if cmd == SNAPSHOT_COMMAND {
                    let value = attribute(&attributes, CLONE_UUID_ATTR)
                        .and_then(|value| <[u8; 16]>::try_from(value).ok())
                        .ok_or(FramingError::Attributes { offset, cmd })?;
                    Some(value)
                } else {
                    None
                };
                if self.expected.is_some_and(|expected| expected != parent) {
                    return Err(FramingError::Parent { offset });
                }
                self.own = own;
                self.parent = parent;
                Ok(())
            }
            SUBVOL_COMMAND | SNAPSHOT_COMMAND => Err(FramingError::Subvolume { offset, cmd }),
            _ if first => Err(FramingError::Subvolume { offset, cmd }),
            MKNOD_COMMAND | MKFIFO_COMMAND | MKSOCK_COMMAND => {
                Err(FramingError::SpecialFile { offset, cmd })
            }
            CLONE_COMMAND => {
                let attributes =
                    attributes(payload).ok_or(FramingError::Attributes { offset, cmd })?;
                let source = attribute(&attributes, CLONE_UUID_ATTR);
                let allowed = |uuid: [u8; 16]| source == Some(uuid.as_slice());
                if !self.parent.is_some_and(allowed) && !self.own.is_some_and(allowed) {
                    return Err(FramingError::CloneSource { offset });
                }
                if !attribute(&attributes, CLONE_PATH_ATTR).is_some_and(stays_within_subvolume) {
                    return Err(FramingError::ClonePath { offset });
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// A command's attributes in order; `None` when the payload is not exactly a
/// sequence of attributes, or carries one twice.
fn attributes(payload: &[u8]) -> Option<Vec<(u16, &[u8])>> {
    let mut attributes = Vec::new();
    let mut seen = [0_u64; 1024];
    let mut rest = payload;
    while !rest.is_empty() {
        let [t0, t1, l0, l1, tail @ ..] = rest else {
            return None;
        };
        let attr = u16::from_le_bytes([*t0, *t1]);
        let (value, after) = tail.split_at_checked(usize::from(u16::from_le_bytes([*l0, *l1])))?;
        let word = seen.get_mut(usize::from(attr >> 6))?;
        let bit = 1_u64 << (attr & 63);
        if *word & bit != 0 {
            return None;
        }
        *word |= bit;
        attributes.push((attr, value));
        rest = after;
    }
    Some(attributes)
}

fn attribute<'a>(attributes: &[(u16, &'a [u8])], kind: u16) -> Option<&'a [u8]> {
    attributes
        .iter()
        .find(|(attr, _)| *attr == kind)
        .map(|(_, value)| *value)
}

/// Whether a `CLONE_PATH` names a non-root entry inside the subvolume it is
/// relative to: it is non-empty, relative, holds no NUL, has no `..` component,
/// and has at least one real path component (not `.` or empty).
fn stays_within_subvolume(path: &[u8]) -> bool {
    !path.is_empty()
        && !path.starts_with(b"/")
        && !path.contains(&0)
        && !path
            .split(|byte| *byte == b'/')
            .any(|component| component == b"..")
        && path
            .split(|byte| *byte == b'/')
            .any(|component| !component.is_empty() && component != b".")
}

/// Most partial streams [`last_complete_stream`] passes over: a restarted send
/// leaves one per restart, and restarts are rare. A partial stream is a
/// header whose first command passes its CRC, so a send stream stored in the
/// sent subvolume's own files can count as one too.
const MAX_PARTIAL_STREAMS: usize = 64;
/// Most header-shaped runs of bytes whose first command fails that
/// [`last_complete_stream`] passes over. Each costs one read of at most
/// [`SALVAGE_CHUNK`]; the cap bounds the search when file data holds many.
const MAX_HEADER_LOOKALIKES: usize = 4096;
const SALVAGE_CHUNK: usize = 1 << 20;
const STREAM_HEADER: usize = 17;

/// Where the complete stream of a restarted send begins.
///
/// A send the kernel restarted mid-pipe leaves its partial output followed by a
/// complete stream of the same read-only snapshot. Returns the offset of the
/// earliest stream header from which every command passes its CRC and the
/// stream ends with END exactly at the length `file` had when the search
/// began; bytes appended during the search are not read. `Some(0)` means
/// `file` is already one valid stream; `None` means no header starts a valid
/// stream, so nothing can be salvaged.
/// The earliest valid header is the complete stream's own: a header-shaped run
/// of bytes inside its payload cannot validate past the next real command.
///
/// Each header is validated as the scan reaches it, so the search reads the
/// file once plus each candidate's stream. It gives up after
/// `MAX_PARTIAL_STREAMS` partial streams or `MAX_HEADER_LOOKALIKES`
/// header-shaped runs, and returns `None` once `stopped` returns true; it is
/// checked before every read.
pub fn last_complete_stream(
    file: &std::fs::File,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<u64>> {
    last_complete_stream_with_parent(file, None, stopped)
}

/// Like [`last_complete_stream`], but only accepts a complete stream whose
/// first command names `parent` (`Some` for an incremental stream, `None` for a
/// full stream).
pub fn last_complete_stream_expecting_parent(
    file: &std::fs::File,
    parent: Option<uuid::Uuid>,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<u64>> {
    last_complete_stream_with_parent(file, Some(parent), stopped)
}

fn last_complete_stream_with_parent(
    file: &std::fs::File,
    expected_parent: Option<Option<uuid::Uuid>>,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<u64>> {
    let len = file.metadata()?.len();
    let chunk = usize::try_from(len)
        .map_or(SALVAGE_CHUNK, |len| len.min(SALVAGE_CHUNK))
        .max(1);
    let (mut buf, mut validate_buf) = (vec![0; chunk], vec![0; chunk]);
    let (mut partial_streams, mut lookalikes) = (0, 0);
    // Unscanned tail of the previous read, then the new read; `base` is the
    // file offset of `window[0]`.
    let mut window = Vec::with_capacity(chunk + STREAM_HEADER);
    let (mut base, mut next) = (0u64, 0u64);
    loop {
        if stopped() {
            return Ok(None);
        }
        let read = read_within(file, &mut buf, next, len)?;
        next += read as u64;
        window.extend_from_slice(buf.get(..read).unwrap_or_default());
        let mut at = 0;
        while let Some(skip) = window
            .get(at..)
            .and_then(|rest| rest.iter().position(|&byte| byte == MAGIC[0]))
        {
            at += skip;
            let Some(header) = window.get(at..at + STREAM_HEADER) else {
                break;
            };
            if is_stream_header(header) {
                let offset = base + at as u64;
                match stream_from(
                    file,
                    offset,
                    len,
                    expected_parent,
                    &mut validate_buf,
                    stopped,
                )? {
                    Candidate::Complete => return Ok(Some(offset)),
                    Candidate::Partial => {
                        partial_streams += 1;
                        if partial_streams == MAX_PARTIAL_STREAMS {
                            return Ok(None);
                        }
                    }
                    Candidate::NotAStream => {
                        lookalikes += 1;
                        if lookalikes == MAX_HEADER_LOOKALIKES {
                            return Ok(None);
                        }
                    }
                }
            }
            at += 1;
        }
        if read == 0 {
            return Ok(None);
        }
        // Keep the bytes that may begin a header the next read completes.
        let keep_from = window.len().saturating_sub(STREAM_HEADER - 1);
        window.drain(..keep_from);
        base += keep_from as u64;
    }
}

/// What a stream header found by [`last_complete_stream`] starts.
enum Candidate {
    /// A valid stream that ends with END exactly at the end of the file.
    Complete,
    /// A stream whose first command passes its CRC but that does not run to
    /// the end of the file, such as a restart's partial output.
    Partial,
    /// Header-shaped bytes whose first command fails, or a stop.
    NotAStream,
}

/// Read size for a scan of `file`: whole small files, else [`SALVAGE_CHUNK`].
/// Read into `buf` at `offset`, but not past `len`.
fn read_within(
    file: &std::fs::File,
    buf: &mut [u8],
    offset: u64,
    len: u64,
) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt;
    let want = usize::try_from(len.saturating_sub(offset))
        .unwrap_or(usize::MAX)
        .min(buf.len());
    if want == 0 {
        return Ok(0);
    }
    file.read_at(buf.get_mut(..want).unwrap_or_default(), offset)
}

fn is_stream_header(header: &[u8]) -> bool {
    let version = header
        .get(MAGIC.len()..)
        .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
        .map(u32::from_le_bytes);
    header.starts_with(MAGIC) && version == Some(1)
}

fn stream_from(
    file: &std::fs::File,
    offset: u64,
    len: u64,
    expected_parent: Option<Option<uuid::Uuid>>,
    buf: &mut [u8],
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Candidate> {
    let mut framing = match expected_parent {
        Some(parent) => SendStreamFraming::expecting_parent(parent),
        None => SendStreamFraming::new(),
    };
    let mut at = offset;
    let failed = |framing: &SendStreamFraming| {
        if framing.passed_first_command() {
            Candidate::Partial
        } else {
            Candidate::NotAStream
        }
    };
    loop {
        if stopped() {
            return Ok(Candidate::NotAStream);
        }
        let read = read_within(file, buf, at, len)?;
        if read == 0 {
            return Ok(match framing.finish() {
                Ok(()) => Candidate::Complete,
                Err(_) => failed(&framing),
            });
        }
        if framing.feed(buf.get(..read).unwrap_or_default()).is_err() {
            return Ok(failed(&framing));
        }
        at += read as u64;
    }
}

/// `BTRFS_SEND_C_SUBVOL`: a full stream's first command.
const SUBVOL_COMMAND: u16 = 1;
/// `BTRFS_SEND_C_SNAPSHOT`: an incremental stream's first command.
const SNAPSHOT_COMMAND: u16 = 2;
/// `BTRFS_SEND_C_MKNOD`, `BTRFS_SEND_C_MKFIFO` and `BTRFS_SEND_C_MKSOCK`.
const MKNOD_COMMAND: u16 = 5;
const MKFIFO_COMMAND: u16 = 6;
const MKSOCK_COMMAND: u16 = 7;
/// `BTRFS_SEND_C_CLONE`.
const CLONE_COMMAND: u16 = 16;
/// `BTRFS_SEND_A_UUID`: on `SUBVOL` and `SNAPSHOT`, the subvolume's own UUID.
const UUID_ATTR: u16 = 1;
/// `BTRFS_SEND_A_CLONE_UUID`: on `SNAPSHOT`, the parent's received UUID, or
/// its own UUID when it has none; on `CLONE`, the source subvolume's.
const CLONE_UUID_ATTR: u16 = 20;
/// `BTRFS_SEND_A_CLONE_PATH`: on `CLONE`, the source path within its subvolume.
const CLONE_PATH_ATTR: u16 = 22;
/// A command header: length, command and CRC.
const COMMAND_HEADER: usize = 10;

fn parse_first_command_parent(
    cmd: u16,
    payload: &[u8],
) -> Result<Option<uuid::Uuid>, &'static str> {
    if cmd == SUBVOL_COMMAND {
        return Ok(None);
    }
    if cmd != SNAPSHOT_COMMAND {
        return Err("send stream starts with neither SUBVOL nor SNAPSHOT");
    }
    let mut rest = payload;
    while let [t0, t1, l0, l1, tail @ ..] = rest {
        let attr = u16::from_le_bytes([*t0, *t1]);
        let attr_len = usize::from(u16::from_le_bytes([*l0, *l1]));
        let Some((value, after)) = tail.split_at_checked(attr_len) else {
            break;
        };
        if attr == CLONE_UUID_ATTR {
            return uuid::Uuid::from_slice(value)
                .map(Some)
                .map_err(|_| "send stream's CLONE_UUID isn't 16 bytes");
        }
        rest = after;
    }
    Err("send stream's SNAPSHOT command carries no CLONE_UUID")
}

/// The UUID an incremental stream at the start of `file` needs its parent to
/// carry as its received UUID: the `CLONE_UUID` of its first command,
/// `SNAPSHOT`. `None` for a full stream, whose first command is `SUBVOL`.
///
/// Only the first stream is read. Every stream a restarted send leaves in a
/// file comes from a send of the same subvolume against the same parent, so
/// its later streams name the same one; a receive prepared for this parent
/// ([`SendStreamFraming::expecting_parent`]) checks that of each stream it
/// receives, salvaged or not.
pub fn incremental_parent_uuid(file: &std::fs::File) -> std::io::Result<Option<uuid::Uuid>> {
    incremental_parent_uuid_at(file, 0, &|| false)
}

/// Like [`incremental_parent_uuid`], checking `stopped` before every positional
/// read so a cancelled or expired lookup does no reads.
pub fn incremental_parent_uuid_within(
    file: &std::fs::File,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<uuid::Uuid>> {
    incremental_parent_uuid_at(file, 0, stopped)
}

/// The parent a receive of `file` is prepared for: that of its first stream
/// ([`incremental_parent_uuid`]) or, when a restarted send left its first
/// command unreadable or failing its CRC, that of the complete stream the
/// receive salvages ([`last_complete_stream`]). `None` for a full stream;
/// the first stream's error when no complete stream follows it.
pub fn received_stream_parent_uuid(
    file: &std::fs::File,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<uuid::Uuid>> {
    received_stream_parent_and_offset(file, stopped).map(|(parent, _)| parent)
}

/// Like [`received_stream_parent_uuid`], also returning the byte offset of the
/// complete salvaged stream (`Some(offset)` with `offset > 0`) when the first
/// command at offset 0 was unreadable and salvage succeeded.
pub fn received_stream_parent_and_offset(
    file: &std::fs::File,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<(Option<uuid::Uuid>, Option<u64>)> {
    match incremental_parent_uuid_at(file, 0, stopped) {
        Ok(parent) => Ok((parent, None)),
        Err(first)
            if matches!(
                first.kind(),
                std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof
            ) =>
        {
            recover_stream_parent_and_offset(file, first, stopped)
        }
        Err(other) => Err(other),
    }
}

/// Recover the parent UUID and stream offset of a complete stream following an
/// unreadable first command (`first`). Returns `Err(first)` if no complete
/// stream is found, or `ErrorKind::Interrupted` when `stopped` triggers.
pub fn recover_stream_parent_and_offset(
    file: &std::fs::File,
    first: std::io::Error,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<(Option<uuid::Uuid>, Option<u64>)> {
    match last_complete_stream(file, stopped)? {
        Some(offset) if offset > 0 => {
            let parent = incremental_parent_uuid_at(file, offset, stopped)?;
            Ok((parent, Some(offset)))
        }
        _ if stopped() => Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "parent lookup stopped",
        )),
        _ => Err(first),
    }
}

/// [`incremental_parent_uuid`] of the stream starting at `offset`. The first
/// command must pass its CRC, and `stopped` is checked before every read.
fn incremental_parent_uuid_at(
    file: &std::fs::File,
    offset: u64,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<uuid::Uuid>> {
    use std::os::unix::fs::FileExt;
    let invalid =
        |message: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, message.to_string());
    let check_stopped = || {
        if stopped() {
            Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "parent lookup stopped",
            ))
        } else {
            Ok(())
        }
    };
    check_stopped()?;
    let mut head = [0u8; STREAM_HEADER + COMMAND_HEADER];
    file.read_exact_at(&mut head, offset)?;
    let (stream, command) = head.split_at(STREAM_HEADER);
    if !is_stream_header(stream) {
        return Err(invalid("not a btrfs send stream"));
    }
    let [l0, l1, l2, l3, c0, c1, s0, s1, s2, s3] = <[u8; COMMAND_HEADER]>::try_from(command)
        .map_err(|_| invalid("send stream's first command header is short"))?;
    let len = u32::from_le_bytes([l0, l1, l2, l3]);
    let cmd = u16::from_le_bytes([c0, c1]);
    if cmd != SUBVOL_COMMAND && cmd != SNAPSHOT_COMMAND {
        return Err(invalid(
            "send stream starts with neither SUBVOL nor SNAPSHOT",
        ));
    }
    if len > MAX_COMMAND_LEN {
        return Err(invalid("send stream's first command is too long"));
    }
    check_stopped()?;
    let mut payload = vec![0u8; len as usize];
    file.read_exact_at(
        &mut payload,
        offset.saturating_add((STREAM_HEADER + COMMAND_HEADER) as u64),
    )?;
    // A send restarted inside this command leaves the next stream's bytes
    // where its payload would be; only a command that passes its CRC is read.
    let mut digest = CRC32C.digest();
    digest.update(&[l0, l1, l2, l3, c0, c1, 0, 0, 0, 0]);
    digest.update(&payload);
    if digest.finalize() != u32::from_le_bytes([s0, s1, s2, s3]) {
        return Err(invalid("send stream's first command fails its CRC"));
    }
    let attributes = attributes(&payload).ok_or_else(|| {
        invalid("send stream's first command carries a malformed or repeated attribute")
    })?;
    if cmd == SUBVOL_COMMAND {
        return Ok(None);
    }
    match attribute(&attributes, CLONE_UUID_ATTR) {
        Some(value) => uuid::Uuid::from_slice(value)
            .map(Some)
            .map_err(|_| invalid("send stream's CLONE_UUID isn't 16 bytes")),
        None => Err(invalid(
            "send stream's SNAPSHOT command carries no CLONE_UUID",
        )),
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum StreamFilterError {
    #[error(transparent)]
    Framing(#[from] FramingError),
    #[error("invalid first send command at offset {offset}: {detail}")]
    InvalidFirstCommand { offset: u64, detail: &'static str },
}

#[derive(Debug)]
pub enum FilterError<E> {
    Framing(StreamFilterError),
    Emit(E),
}

enum FilterPhase {
    StreamHeader,
    CommandHeader,
    CommandPayload { cmd: u16, expected_total: usize },
    Ended,
}

/// Command-buffered protocol v1 filter over a streaming btrfs send input.
///
/// Buffers at most one complete item (the 17-byte stream header, or one command
/// header plus its <= 1 MiB payload), verifies it with [`SendStreamFraming`]
/// (magic, v1, allowed command opcodes 1..=22, length cap, per-command CRC-32C,
/// exact `END`, no trailing bytes), validates the first command's parent UUID
/// (`SUBVOL` or `SNAPSHOT` with a 16-byte `CLONE_UUID`), and only then passes
/// the verified bytes to `emit`. No unvalidated byte ever reaches `btrfs receive`.
pub struct ValidatingCommandFilter {
    framing: SendStreamFraming,
    phase: FilterPhase,
    buf: Vec<u8>,
    first_command_parent: Option<Option<uuid::Uuid>>,
    first_command_seen: bool,
    failed: Option<StreamFilterError>,
}

impl ValidatingCommandFilter {
    #[expect(
        clippy::new_without_default,
        reason = "a filter belongs to one stream and is created where that stream starts"
    )]
    pub fn new() -> Self {
        Self {
            framing: SendStreamFraming::new(),
            phase: FilterPhase::StreamHeader,
            buf: Vec::with_capacity(64 * 1024),
            first_command_parent: None,
            first_command_seen: false,
            failed: None,
        }
    }

    fn record_failure<E>(&mut self, err: impl Into<StreamFilterError>) -> FilterError<E> {
        let err = err.into();
        self.failed = Some(err.clone());
        FilterError::Framing(err)
    }

    /// Parent UUID extracted from the validated first command: `Some(Some(uuid))`
    /// for a valid `SNAPSHOT` command, `Some(None)` for `SUBVOL`, and `None`
    /// before the first command has been validated.
    pub fn parent_uuid(&self) -> Option<Option<uuid::Uuid>> {
        self.first_command_parent
    }

    /// Feed arbitrary incoming bytes and emit every complete, CRC-verified item
    /// in order.
    pub fn feed<E>(
        &mut self,
        mut data: &[u8],
        mut emit: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), FilterError<E>> {
        if let Some(err) = self.failed.clone() {
            return Err(FilterError::Framing(err));
        }
        while !data.is_empty() {
            match self.phase {
                FilterPhase::StreamHeader => {
                    let need = STREAM_HEADER.saturating_sub(self.buf.len());
                    let take = data.len().min(need);
                    let Some((head, tail)) = data.split_at_checked(take) else {
                        break;
                    };
                    self.buf.extend_from_slice(head);
                    data = tail;
                    if self.buf.len() == STREAM_HEADER {
                        if let Err(err) = self.framing.feed(&self.buf) {
                            return Err(self.record_failure(err));
                        }
                        emit(&self.buf).map_err(FilterError::Emit)?;
                        self.buf.clear();
                        self.phase = FilterPhase::CommandHeader;
                    }
                }
                FilterPhase::CommandHeader => {
                    let need = COMMAND_HEADER.saturating_sub(self.buf.len());
                    let take = data.len().min(need);
                    let Some((head, tail)) = data.split_at_checked(take) else {
                        break;
                    };
                    self.buf.extend_from_slice(head);
                    data = tail;
                    if let Ok([l0, l1, l2, l3, c0, c1, ..]) =
                        <[u8; COMMAND_HEADER]>::try_from(self.buf.as_slice())
                    {
                        let len = u32::from_le_bytes([l0, l1, l2, l3]);
                        let cmd = u16::from_le_bytes([c0, c1]);
                        if !(1..=22).contains(&cmd) {
                            return Err(self.record_failure(FramingError::Command {
                                offset: self.framing.offset,
                                cmd,
                            }));
                        }
                        if len > MAX_COMMAND_LEN {
                            return Err(self.record_failure(FramingError::CommandTooLarge {
                                offset: self.framing.offset,
                                len,
                            }));
                        }
                        let expected_total = COMMAND_HEADER + (len as usize);
                        if len == 0 {
                            let cmd_offset = self.framing.offset;
                            if let Err(err) = self.framing.feed(&self.buf) {
                                return Err(self.record_failure(err));
                            }
                            if !self.first_command_seen {
                                let parent = match parse_first_command_parent(cmd, &[]) {
                                    Ok(parent) => parent,
                                    Err(detail) => {
                                        return Err(self.record_failure(
                                            StreamFilterError::InvalidFirstCommand {
                                                offset: cmd_offset,
                                                detail,
                                            },
                                        ));
                                    }
                                };
                                self.first_command_seen = true;
                                self.first_command_parent = Some(parent);
                            }
                            emit(&self.buf).map_err(FilterError::Emit)?;
                            self.buf.clear();
                            self.phase = if cmd == END_COMMAND {
                                FilterPhase::Ended
                            } else {
                                FilterPhase::CommandHeader
                            };
                        } else {
                            self.phase = FilterPhase::CommandPayload {
                                cmd,
                                expected_total,
                            };
                        }
                    }
                }
                FilterPhase::CommandPayload {
                    cmd,
                    expected_total,
                } => {
                    let need = expected_total.saturating_sub(self.buf.len());
                    let take = data.len().min(need);
                    let Some((head, tail)) = data.split_at_checked(take) else {
                        break;
                    };
                    self.buf.extend_from_slice(head);
                    data = tail;
                    if self.buf.len() == expected_total {
                        let cmd_offset = self.framing.offset;
                        if let Err(err) = self.framing.feed(&self.buf) {
                            return Err(self.record_failure(err));
                        }
                        if !self.first_command_seen {
                            let payload = self.buf.get(COMMAND_HEADER..).unwrap_or(&[]);
                            let parent = match parse_first_command_parent(cmd, payload) {
                                Ok(parent) => parent,
                                Err(detail) => {
                                    return Err(self.record_failure(
                                        StreamFilterError::InvalidFirstCommand {
                                            offset: cmd_offset,
                                            detail,
                                        },
                                    ));
                                }
                            };
                            self.first_command_seen = true;
                            self.first_command_parent = Some(parent);
                        }
                        emit(&self.buf).map_err(FilterError::Emit)?;
                        self.buf.clear();
                        self.phase = if cmd == END_COMMAND {
                            FilterPhase::Ended
                        } else {
                            FilterPhase::CommandHeader
                        };
                    }
                }
                FilterPhase::Ended => {
                    return Err(self.record_failure(FramingError::DataAfterEnd {
                        offset: self.framing.offset,
                    }));
                }
            }
        }
        Ok(())
    }

    /// Require that the stream ended cleanly at its `END` command with no
    /// trailing partial bytes or prior framing failure.
    pub fn finish(&self) -> Result<(), StreamFilterError> {
        if let Some(err) = self.failed.clone() {
            return Err(err);
        }
        if !self.buf.is_empty() {
            return Err(FramingError::Truncated {
                offset: self.framing.offset,
            }
            .into());
        }
        self.framing.finish().map_err(Into::into)
    }
}

#[cfg(test)]
mod tests;
