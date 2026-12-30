//! `hand_volume`: the node manager gives a volume server one volume, as one
//! line and the files of the volume. The server opens nothing by name.
//!
//! The order of the files is fixed: the device (when `device_file`), the
//! record, the write file's data and index, the device lock, the server's
//! claim lock, the marks flush-failed, server-open, write and blank, each
//! whole layer (oldest first), the layer socket, and for each partial layer
//! its `.part` and `.present`.

use std::fs::File;
use std::os::fd::OwnedFd;
use std::path::{Component, Path, PathBuf};

use rustix::fs::{FileType, OFlags, fcntl_getfl, fstat};
use rustix::net::{AddressFamily, SocketType, sockopt};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Recovery, RoomLimits};

#[cfg(test)]
mod tests;

/// The version of the line that this crate writes and takes.
pub const HAND_VERSION: u32 = 1;
const VERB: &str = "hand_volume";
/// The socket of the hand-overs, in the server's folder.
pub const HAND_SOCKET: &str = "hand.sock";

const STATE_VERB: &str = "volume_state";

/// Asks what the server holds of one volume. It goes to [`HAND_SOCKET`] with
/// no file, and is answered [`HandAnswer::VolumeState`] or
/// [`HandAnswer::NoSuchVolume`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VolumeStateQuery {
    pub volume: Uuid,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryLine {
    version: u32,
    verb: String,
    files: usize,
    volume: Uuid,
}

impl VolumeStateQuery {
    /// The request's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        let line = QueryLine {
            version: HAND_VERSION,
            verb: STATE_VERB.to_owned(),
            files: 0,
            volume: self.volume,
        };
        let mut bytes = serde_json::to_vec(&line).map_err(|_| HandError::BadRequest)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    /// The query of a line that `files` files came with.
    pub fn decode(line: &[u8], files: usize) -> Result<Self, HandError> {
        let line: QueryLine = serde_json::from_slice(line).map_err(|_| HandError::BadRequest)?;
        let right = line.version == HAND_VERSION && line.verb == STATE_VERB;
        if !right || line.files != 0 || files != 0 {
            return Err(HandError::BadRequest);
        }
        Ok(Self {
            volume: line.volume,
        })
    }
}

/// How the server has a volume that it was handed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VolumeState {
    Served,
    /// Stopped well.
    Released,
    Failed,
}

const NEXT_WRITE_VERB: &str = "next_write_file";
const ADOPTED_LIST_VERB: &str = "adopted_list";
const LET_GO_VERB: &str = "let_go";
const LAYER_SOCKET_VERB: &str = "layer_socket";
/// The files of a [`NextWriteFile`].
pub const NEXT_WRITE_FILES: usize = 5;

/// The line of a message about a volume that the server was handed.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SeqLine {
    version: u32,
    verb: String,
    files: usize,
    volume: Uuid,
    owner_tag: u64,
    seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    write: Option<Uuid>,
}

impl SeqLine {
    fn encode(&self) -> Result<Vec<u8>, HandError> {
        let mut bytes = serde_json::to_vec(self).map_err(|_| HandError::BadRequest)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    fn decode(line: &[u8], verb: &str, want: usize, got: usize) -> Result<Self, HandError> {
        let line: Self = serde_json::from_slice(line).map_err(|_| HandError::BadRequest)?;
        if line.version != HAND_VERSION || line.verb != verb || line.seq == 0 {
            return Err(HandError::BadRequest);
        }
        if line.files != want || got != want {
            return Err(HandError::WrongFileCount { want, got });
        }
        Ok(line)
    }
}

/// Gives the server the files of the write file that a seal of the volume will
/// switch to, ahead of the seal. The server holds them until a seal switch
/// names `write`; a second message replaces files that were not used.
///
/// The files, in order: the record as it is now (read-only), the new data and
/// index files, and the new file's write mark and blank mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextWriteFile {
    pub volume: Uuid,
    pub owner_tag: u64,
    pub seq: u64,
    /// The ID of the new write file.
    pub write: Uuid,
}

impl NextWriteFile {
    /// The request's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        SeqLine {
            version: HAND_VERSION,
            verb: NEXT_WRITE_VERB.to_owned(),
            files: NEXT_WRITE_FILES,
            volume: self.volume,
            owner_tag: self.owner_tag,
            seq: self.seq,
            write: Some(self.write),
        }
        .encode()
    }

    /// The request of a line that `files` files came with.
    pub fn decode(line: &[u8], files: usize) -> Result<Self, HandError> {
        let line = SeqLine::decode(line, NEXT_WRITE_VERB, NEXT_WRITE_FILES, files)?;
        Ok(Self {
            volume: line.volume,
            owner_tag: line.owner_tag,
            seq: line.seq,
            write: line.write.ok_or(HandError::BadRequest)?,
        })
    }

    /// Gives each file its place, after looking at its kind and access. On an
    /// error every file is closed.
    pub fn sort(files: Vec<OwnedFd>) -> Result<NextWriteFiles, HandError> {
        let (want, got) = (NEXT_WRITE_FILES, files.len());
        if got != want {
            return Err(HandError::WrongFileCount { want, got });
        }
        let mut next = Next {
            files: files.into_iter(),
            position: 0,
            want,
        };
        Ok(NextWriteFiles {
            record: next.regular(OFlags::RDONLY, None)?,
            data: next.regular(OFlags::RDWR, Some(0))?,
            index: next.regular(OFlags::RDWR, Some(0))?,
            write_mark: next.regular(OFlags::RDWR, None)?,
            blank_mark: next.regular(OFlags::RDWR, None)?,
        })
    }
}

/// The files of a [`NextWriteFile`], each in its place.
#[derive(Debug)]
pub struct NextWriteFiles {
    pub record: File,
    pub data: File,
    pub index: File,
    pub write_mark: File,
    pub blank_mark: File,
}

/// The files of an [`AdoptedList`].
pub const ADOPTED_LIST_FILES: usize = 2;

/// The line of an [`AdoptedList`]. It spells nothing of the list: the record
/// that comes with it does.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdoptedLine {
    version: u32,
    verb: String,
    files: usize,
    volume: Uuid,
    device_id: u32,
    owner_tag: u64,
    seq: u64,
    boot_id: String,
    merged: Uuid,
}

/// Gives the server the record of the volume after a merged layer was adopted
/// into it, and the merged layer's data file.
///
/// The files, in order: the record as it is now and the data file of the layer
/// `merged`, both read-only. It is answered [`HandAnswer::ListPending`],
/// [`HandAnswer::ListServes`] or [`HandAnswer::ListRefused`]. The same message
/// with the same record bytes, and a higher `seq`, is answered with where that
/// list stands now. That the list was not taken is answered once: the message
/// after that is judged as a new one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptedList {
    pub volume: Uuid,
    pub device_id: u32,
    pub owner_tag: u64,
    pub seq: u64,
    pub boot_id: String,
    /// The ID of the merged layer.
    pub merged: Uuid,
}

impl AdoptedList {
    /// The request's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        let line = AdoptedLine {
            version: HAND_VERSION,
            verb: ADOPTED_LIST_VERB.to_owned(),
            files: ADOPTED_LIST_FILES,
            volume: self.volume,
            device_id: self.device_id,
            owner_tag: self.owner_tag,
            seq: self.seq,
            boot_id: self.boot_id.clone(),
            merged: self.merged,
        };
        let mut bytes = serde_json::to_vec(&line).map_err(|_| HandError::BadRequest)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    /// The request of a line that `files` files came with.
    pub fn decode(line: &[u8], files: usize) -> Result<Self, HandError> {
        let line: AdoptedLine = serde_json::from_slice(line).map_err(|_| HandError::BadRequest)?;
        if line.version != HAND_VERSION || line.verb != ADOPTED_LIST_VERB || line.seq == 0 {
            return Err(HandError::BadRequest);
        }
        let (want, got) = (ADOPTED_LIST_FILES, files);
        if line.files != want || got != want {
            return Err(HandError::WrongFileCount { want, got });
        }
        Ok(Self {
            volume: line.volume,
            device_id: line.device_id,
            owner_tag: line.owner_tag,
            seq: line.seq,
            boot_id: line.boot_id,
            merged: line.merged,
        })
    }

    /// Gives each file its place, after looking at its kind and access. On an
    /// error every file is closed.
    pub fn sort(files: Vec<OwnedFd>) -> Result<AdoptedListFiles, HandError> {
        let (want, got) = (ADOPTED_LIST_FILES, files.len());
        if got != want {
            return Err(HandError::WrongFileCount { want, got });
        }
        let mut next = Next {
            files: files.into_iter(),
            position: 0,
            want,
        };
        Ok(AdoptedListFiles {
            record: next.regular(OFlags::RDONLY, None)?,
            merged: next.regular(OFlags::RDONLY, None)?,
        })
    }
}

/// The files of an [`AdoptedList`], each in its place.
#[derive(Debug)]
pub struct AdoptedListFiles {
    pub record: File,
    pub merged: File,
}

/// Why an adopted list does not serve. The layers that served go on serving.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ListRefusal {
    #[error("the record does not list the merged layer")]
    NotListed,
    #[error("a layer of the record is not a sealed file here")]
    NotWhole,
    #[error("the merged file does not have the length that the record gives")]
    AnotherSize,
    #[error("the server did not open the list, or it does not fit what it serves")]
    NotTaken,
}

/// Tells the server to close every file of a volume that it no longer serves.
/// It goes with no file. A failed volume stays failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LetGo {
    pub volume: Uuid,
    pub owner_tag: u64,
    pub seq: u64,
}

impl LetGo {
    /// The request's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        SeqLine {
            version: HAND_VERSION,
            verb: LET_GO_VERB.to_owned(),
            files: 0,
            volume: self.volume,
            owner_tag: self.owner_tag,
            seq: self.seq,
            write: None,
        }
        .encode()
    }

    /// The request of a line that `files` files came with.
    pub fn decode(line: &[u8], files: usize) -> Result<Self, HandError> {
        let line = SeqLine::decode(line, LET_GO_VERB, 0, files)?;
        if line.write.is_some() {
            return Err(HandError::BadRequest);
        }
        Ok(Self {
            volume: line.volume,
            owner_tag: line.owner_tag,
            seq: line.seq,
        })
    }
}

/// Gives the server a new layer socket for a volume it serves, in place of the
/// one whose other end went with the node manager's process. It goes with that
/// socket alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LayerSocket {
    pub volume: Uuid,
    pub owner_tag: u64,
    pub seq: u64,
}

impl LayerSocket {
    /// The request's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        SeqLine {
            version: HAND_VERSION,
            verb: LAYER_SOCKET_VERB.to_owned(),
            files: 1,
            volume: self.volume,
            owner_tag: self.owner_tag,
            seq: self.seq,
            write: None,
        }
        .encode()
    }

    /// The request of a line that `files` files came with.
    pub fn decode(line: &[u8], files: usize) -> Result<Self, HandError> {
        let line = SeqLine::decode(line, LAYER_SOCKET_VERB, 1, files)?;
        if line.write.is_some() {
            return Err(HandError::BadRequest);
        }
        Ok(Self {
            volume: line.volume,
            owner_tag: line.owner_tag,
            seq: line.seq,
        })
    }

    /// The socket, after looking at its kind.
    pub fn sort(files: Vec<OwnedFd>) -> Result<OwnedFd, HandError> {
        let got = files.len();
        if got != 1 {
            return Err(HandError::WrongFileCount { want: 1, got });
        }
        let mut next = Next {
            files: files.into_iter(),
            position: 0,
            want: 1,
        };
        next.socket()
    }
}

/// The name of the control socket of a volume.
pub const VOLUME_SOCKET: &str = "s.sock";

/// Whether `socket` is a full path to a [`VOLUME_SOCKET`] with no step up.
fn is_volume_socket(socket: &Path) -> bool {
    socket.is_absolute()
        && socket.file_name() == Some(VOLUME_SOCKET.as_ref())
        && !socket.components().any(|part| part == Component::ParentDir)
}

/// The most layers of one volume.
pub const MOST_LAYERS: usize = 255;
/// The largest layer.
pub const MOST_LAYER_BYTES: u64 = 1 << 40;
/// The bytes of a partial layer that one byte of `.present` stands for, in a
/// copy made with a piece list of format 1: [`LayerForm::Partial`].
pub const PIECE_BYTES: u64 = 4 << 20;
/// The same in a copy of [`LayerForm::SmallPartial`].
pub const SMALL_PIECE_BYTES: u64 = 256 << 10;
/// The files of a volume besides the device, the layers and the socket: the
/// record, data, index, two locks and four marks.
const WRITE_SIDE_FILES: usize = 9;

/// How a layer is on this host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LayerForm {
    /// The sealed file.
    Whole,
    /// `.part` and `.present`: pieces are fetched as they are read. A byte
    /// of `.present` stands for [`PIECE_BYTES`].
    Partial,
    /// The same, with [`SMALL_PIECE_BYTES`] for each byte.
    #[serde(rename = "partial_256k")]
    SmallPartial,
}

impl LayerForm {
    /// The bytes that one byte of `.present` stands for. `None` for a whole
    /// layer.
    #[must_use]
    pub fn piece_bytes(self) -> Option<u64> {
        match self {
            Self::Whole => None,
            Self::Partial => Some(PIECE_BYTES),
            Self::SmallPartial => Some(SMALL_PIECE_BYTES),
        }
    }
}

/// One layer of the volume, as the node manager hands it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandedLayer {
    pub id: Uuid,
    pub size: u64,
    pub form: LayerForm,
}

/// The queues of the device, as the node manager added it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub queues: u16,
    pub depth: u16,
    pub io_buf: u32,
    pub flags: u64,
}

/// What the server is told of one volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandVolume {
    pub volume: Uuid,
    pub device_id: u32,
    pub owner_tag: u64,
    /// Goes up with every message of this serve; the first is 1.
    pub seq: u64,
    pub boot_id: String,
    pub recovery: Recovery,
    pub room: RoomLimits,
    pub shape: Shape,
    pub recovering: bool,
    /// Whether the first file is the device.
    pub device_file: bool,
    /// Oldest first.
    pub layers: Vec<HandedLayer>,
    /// The canonical path of the volume's `device.lock` on the node. The
    /// server only makes names from it and opens nothing there.
    pub lock_name: PathBuf,
    /// Where the server binds the volume's control socket: where the node
    /// manager dials, in the server's folder or below it. The server keeps
    /// the volume's marks beside it.
    pub socket: PathBuf,
}

/// Why a hand-over was not taken. Nothing has changed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum HandError {
    #[error("the line is not a hand_volume request")]
    BadRequest,
    #[error("{got} files where the request calls for {want}")]
    WrongFileCount { want: usize, got: usize },
    #[error("file {position}: {why}")]
    WrongFile { position: usize, why: WrongFile },
}

/// What is wrong with one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum WrongFile {
    #[error("it could not be looked at")]
    NoStat,
    #[error("it is not a file of the expected kind")]
    Kind,
    #[error("it is not open with the expected access")]
    Access,
    #[error("it does not have the expected length")]
    Length,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Room {
    node_most_bytes: u64,
    meanwhile_bytes: u64,
    soft_factor: u64,
    hard_factor: u64,
    reserve_bytes: u64,
    write_floor_bytes: u64,
}

/// The line. `files` stands early, so that the first `sendmsg` has it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Line {
    version: u32,
    verb: String,
    files: usize,
    device_file: bool,
    volume: Uuid,
    device_id: u32,
    owner_tag: u64,
    seq: u64,
    boot_id: String,
    recovery: String,
    room: Room,
    queues: u16,
    depth: u16,
    io_buf: u32,
    flags: u64,
    recovering: bool,
    layers: Vec<HandedLayer>,
    lock_name: PathBuf,
    socket: PathBuf,
}

impl HandVolume {
    /// The number of files that go with this request.
    #[must_use]
    pub fn file_count(&self) -> usize {
        let partial = self
            .layers
            .iter()
            .filter(|layer| layer.form != LayerForm::Whole)
            .count();
        // One file for each layer, a second for a partial one, the socket.
        usize::from(self.device_file) + WRITE_SIDE_FILES + self.layers.len() + partial + 1
    }

    /// The request's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        let line = Line {
            version: HAND_VERSION,
            verb: VERB.to_owned(),
            files: self.file_count(),
            device_file: self.device_file,
            volume: self.volume,
            device_id: self.device_id,
            owner_tag: self.owner_tag,
            seq: self.seq,
            boot_id: self.boot_id.clone(),
            recovery: self.recovery.name().to_owned(),
            room: Room {
                node_most_bytes: self.room.node_most_bytes,
                meanwhile_bytes: self.room.meanwhile_bytes,
                soft_factor: self.room.soft_factor,
                hard_factor: self.room.hard_factor,
                reserve_bytes: self.room.reserve_bytes,
                write_floor_bytes: self.room.write_floor_bytes,
            },
            queues: self.shape.queues,
            depth: self.shape.depth,
            io_buf: self.shape.io_buf,
            flags: self.shape.flags,
            recovering: self.recovering,
            layers: self.layers.clone(),
            lock_name: self.lock_name.clone(),
            socket: self.socket.clone(),
        };
        let mut bytes = serde_json::to_vec(&line).map_err(|_| HandError::BadRequest)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    /// The request of a line that `files` files came with.
    pub fn decode(line: &[u8], files: usize) -> Result<Self, HandError> {
        let line: Line = serde_json::from_slice(line).map_err(|_| HandError::BadRequest)?;
        let sized = |layer: &HandedLayer| (1..=MOST_LAYER_BYTES).contains(&layer.size);
        if line.version != HAND_VERSION
            || line.verb != VERB
            || line.seq == 0
            || !line.lock_name.is_absolute()
            || line.lock_name.parent().is_none()
            || !is_volume_socket(&line.socket)
            || line.layers.len() > MOST_LAYERS
            || !line.layers.iter().all(sized)
        {
            return Err(HandError::BadRequest);
        }
        let request = Self {
            volume: line.volume,
            device_id: line.device_id,
            owner_tag: line.owner_tag,
            seq: line.seq,
            boot_id: line.boot_id,
            recovery: Recovery::parse(&line.recovery).map_err(|_| HandError::BadRequest)?,
            room: RoomLimits {
                node_most_bytes: line.room.node_most_bytes,
                meanwhile_bytes: line.room.meanwhile_bytes,
                soft_factor: line.room.soft_factor,
                hard_factor: line.room.hard_factor,
                reserve_bytes: line.room.reserve_bytes,
                write_floor_bytes: line.room.write_floor_bytes,
            },
            shape: Shape {
                queues: line.queues,
                depth: line.depth,
                io_buf: line.io_buf,
                flags: line.flags,
            },
            recovering: line.recovering,
            device_file: line.device_file,
            layers: line.layers,
            lock_name: line.lock_name,
            socket: line.socket,
        };
        let want = request.file_count();
        if line.files != want || files != want {
            return Err(HandError::WrongFileCount { want, got: files });
        }
        Ok(request)
    }

    /// Gives each file its place, after looking at its kind, access and
    /// length. On an error every file is closed.
    pub fn sort(&self, files: Vec<OwnedFd>) -> Result<VolumeFiles, HandError> {
        if files.len() != self.file_count() {
            return Err(HandError::WrongFileCount {
                want: self.file_count(),
                got: files.len(),
            });
        }
        let mut next = Next {
            files: files.into_iter(),
            position: 0,
            want: self.file_count(),
        };
        let device = match self.device_file {
            // Named and not opened: the kernel takes who opens a device for its
            // server, so the server does that itself.
            true => Some(next.take(FileType::CharacterDevice, OFlags::PATH, None)?),
            false => None,
        };
        let record = next.regular(OFlags::RDONLY, None)?;
        let data = next.regular(OFlags::RDWR, None)?;
        let index = next.regular(OFlags::RDWR, None)?;
        let device_lock = next.regular(OFlags::RDWR, None)?;
        let claim_lock = next.regular(OFlags::RDWR, None)?;
        let marks = Marks {
            flush_failed: next.regular(OFlags::RDWR, None)?,
            server_open: next.regular(OFlags::RDWR, None)?,
            write: next.regular(OFlags::RDWR, None)?,
            blank: next.regular(OFlags::RDWR, None)?,
        };
        let mut whole = Vec::new();
        for layer in self.layers.iter().filter(|l| l.form == LayerForm::Whole) {
            whole.push(next.regular(OFlags::RDONLY, Some(layer.size))?);
        }
        let socket = next.socket()?;
        let mut whole = whole.into_iter();
        let mut layers = Vec::new();
        for layer in &self.layers {
            layers.push(match layer.form {
                LayerForm::Whole => LayerFiles::Whole(whole.next().ok_or_else(|| next.short())?),
                LayerForm::Partial | LayerForm::SmallPartial => LayerFiles::Partial {
                    part: next.regular(OFlags::RDONLY, Some(layer.size))?,
                    // The form says the piece size, and the length must fit.
                    present: next.regular(
                        OFlags::RDONLY,
                        layer
                            .form
                            .piece_bytes()
                            .map(|piece| layer.size.div_ceil(piece)),
                    )?,
                },
            });
        }
        Ok(VolumeFiles {
            device,
            record,
            data,
            index,
            device_lock,
            claim_lock,
            marks,
            layers,
            socket,
        })
    }
}

/// The files of one volume, each in its place.
#[derive(Debug)]
pub struct VolumeFiles {
    pub device: Option<File>,
    pub record: File,
    pub data: File,
    pub index: File,
    pub device_lock: File,
    pub claim_lock: File,
    pub marks: Marks,
    /// As [`HandVolume::layers`], oldest first.
    pub layers: Vec<LayerFiles>,
    /// The channel on which the server asks for pieces of partial layers.
    pub socket: OwnedFd,
}

/// The marks of the volume and of its write file.
#[derive(Debug)]
pub struct Marks {
    pub flush_failed: File,
    pub server_open: File,
    pub write: File,
    pub blank: File,
}

#[derive(Debug)]
pub enum LayerFiles {
    Whole(File),
    Partial { part: File, present: File },
}

/// The server's answer to a hand-over.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HandAnswer {
    /// The files are checked and held, and the volume's start has begun.
    Taken,
    BadRequest,
    WrongFileCount {
        want: usize,
        got: usize,
    },
    WrongFile {
        position: usize,
        why: String,
    },
    /// The record does not say what the request says.
    RecordMismatch,
    /// `seq` is not above the highest one taken for this serve.
    OldMessage {
        held: u64,
        got: u64,
    },
    /// The volume is held already.
    VolumeHeld,
    /// Another holder has the lock of the device.
    DeviceHeld,
    /// The server could not open the device.
    DeviceNotOpened {
        why: String,
    },
    /// The volume is held for another owner tag.
    OtherStart,
    TooManyVolumes,
    /// The queues or their depth are over what the rings were made for.
    RingsTooSmall,
    /// The volume failed, and stays so until the sandbox starts again.
    VolumeFailed,
    /// What the server holds of the volume, also after it was released: the
    /// serve and the highest `seq` taken for it.
    VolumeState {
        owner_tag: u64,
        seq: u64,
        state: VolumeState,
    },
    /// The server was never handed the volume.
    NoSuchVolume,
    /// Every file of the volume is closed, as [`LetGo`] asked.
    LetGo,
    /// The list of an [`AdoptedList`] is checked and held. It does not serve
    /// yet: the server opens it, and switches to it at a save.
    ListPending,
    /// The disk has switched to the list.
    ListServes,
    ListRefused {
        why: ListRefusal,
    },
}

#[derive(Serialize, Deserialize)]
struct AnswerLine {
    version: u32,
    #[serde(flatten)]
    answer: HandAnswer,
}

impl HandAnswer {
    /// The answer's line, with its newline.
    pub fn encode(&self) -> Result<Vec<u8>, HandError> {
        let line = AnswerLine {
            version: HAND_VERSION,
            answer: self.clone(),
        };
        let mut bytes = serde_json::to_vec(&line).map_err(|_| HandError::BadRequest)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    pub fn decode(line: &[u8]) -> Result<Self, HandError> {
        let line: AnswerLine = serde_json::from_slice(line).map_err(|_| HandError::BadRequest)?;
        match line.version {
            HAND_VERSION => Ok(line.answer),
            _ => Err(HandError::BadRequest),
        }
    }
}

impl From<HandError> for HandAnswer {
    fn from(error: HandError) -> Self {
        match error {
            HandError::BadRequest => Self::BadRequest,
            HandError::WrongFileCount { want, got } => Self::WrongFileCount { want, got },
            HandError::WrongFile { position, why } => Self::WrongFile {
                position,
                why: why.to_string(),
            },
        }
    }
}

/// The files that are still to be placed.
struct Next {
    files: std::vec::IntoIter<OwnedFd>,
    position: usize,
    want: usize,
}

impl Next {
    fn short(&self) -> HandError {
        HandError::WrongFileCount {
            want: self.want,
            got: self.position,
        }
    }

    fn file(&mut self) -> Result<(usize, OwnedFd), HandError> {
        let file = self.files.next().ok_or_else(|| self.short())?;
        let position = self.position;
        self.position += 1;
        Ok((position, file))
    }

    fn take(
        &mut self,
        kind: FileType,
        access: OFlags,
        length: Option<u64>,
    ) -> Result<File, HandError> {
        let (position, file) = self.file()?;
        let wrong = |why| HandError::WrongFile { position, why };
        let found = fstat(&file).map_err(|_| wrong(WrongFile::NoStat))?;
        if FileType::from_raw_mode(found.st_mode) != kind {
            return Err(wrong(WrongFile::Kind));
        }
        let flags = fcntl_getfl(&file).map_err(|_| wrong(WrongFile::NoStat))?;
        // An `O_PATH` file says read-only and can be neither read nor written,
        // so it is asked for by name.
        if flags & (OFlags::RWMODE | OFlags::PATH) != access {
            return Err(wrong(WrongFile::Access));
        }
        if length.is_some_and(|length| u64::try_from(found.st_size) != Ok(length)) {
            return Err(wrong(WrongFile::Length));
        }
        Ok(File::from(file))
    }

    fn regular(&mut self, access: OFlags, length: Option<u64>) -> Result<File, HandError> {
        self.take(FileType::RegularFile, access, length)
    }

    fn socket(&mut self) -> Result<OwnedFd, HandError> {
        let (position, file) = self.file()?;
        let kind = HandError::WrongFile {
            position,
            why: WrongFile::Kind,
        };
        let seqpacket = sockopt::socket_type(&file).is_ok_and(|t| t == SocketType::SEQPACKET);
        let unix = sockopt::socket_domain(&file).is_ok_and(|d| d == AddressFamily::UNIX);
        if seqpacket && unix {
            Ok(file)
        } else {
            Err(kind)
        }
    }
}
