//! The record of one served volume: one JSON file in the volume's directory
//! on the host that serves it.
//!
//! The record says which layers the volume is made of, which file takes its
//! writes, which device serves it and in which phase the serving is. The
//! caller that starts the program which serves the volume writes the record
//! before that program starts. The program reads it, and the caller reads it
//! again after its own restart.
//!
//! This crate holds the record only: its types, its rules, and its durable
//! read and write through [`RecordDir`]. It starts no process and opens no
//! device and no layer file. It reads no clock: the boot ID and each time
//! come from the caller.
//!
//! One function, [`Record::check`], holds every rule of a record. It runs on
//! each record that is read and on each record before it is written.
//!
//! The file holds exactly the bytes that this crate writes for its record. A
//! file that says the same in other bytes is refused: other spacing or key
//! order, an unknown field, an array in the place of a map, `null` for an
//! absent value, or another spelling of an ID.
//!
//! Two checks come before the format version. A file larger than
//! [`MAX_RECORD_BYTES`] is [`RecordError::TooLarge`]. A file that is not one
//! JSON map with one version is [`RecordError::Malformed`], whatever version
//! it has. Of every other file the version is read first: a file of another
//! version is refused for its version, whatever else it holds. A map that
//! the parser cannot read whole, as one nested too deep, is `Malformed` too:
//! that does not prove an older format, so do not delete a file for it.

use std::collections::BTreeSet;
use std::io;

use pplx_space_atomic_file::AtomicWriteError;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod dir;
mod end_mark;
mod mark;
mod refused_mark;
mod run_mark;
mod sync_marks;
#[cfg(test)]
mod tests;

pub use dir::{Identity, NewWrite, RecordDir, Replace, SealedLayer};
pub use end_mark::{
    END_DIR, END_MARK_FILE, EndMark, PublishedEndMark, clear_end_mark, narrow_end_mark,
    open_end_dir, read_end_mark, write_end_mark,
};
pub use mark::{
    clear_mark, clear_mark_in, mark_is_set, mark_is_set_in, premake_mark, remove_clear_marks,
    server_mark_paths, set_mark, set_mark_in,
};
pub use refused_mark::{RefusedMark, make_refused_mark, refused_mark_path, says_refused_for_room};
pub use run_mark::{
    BegunCheck, CheckId, CheckProof, EndedCheck, Flush, RunId, RunMark, RunWord, Takeover, WordOf,
    WordTrouble, Written, begin_run_mark_check, close_dead_run_mark_check, end_run_mark_check,
    end_run_mark_check_of_ended, look_at_run_mark, note_made, pass_run_mark_on, read_run_mark,
    read_takeover, remove_run_mark_unless_failed, run_mark_path, run_mark_unbegun,
    run_mark_unbegun_path, set_run_mark_failed, settle_ended_flush, takeover_path,
    while_run_mark_locked, write_takeover,
};
pub use sync_marks::{
    SyncLoss, is_sync_mark, is_unproven, sync_failed_mark, sync_loss, sync_marked, syncing_mark,
    unproven_name,
};

/// The format version that this crate reads and writes.
pub const FORMAT_VERSION: u32 = 1;
/// The record's name in the volume's directory.
pub const RECORD_FILE: &str = "server.json";
/// The name of the file that a change fills and then renames over the record.
pub const PENDING_FILE: &str = "server.json.pending";
/// The name of the file that a change locks while it runs.
pub const LOCK_FILE: &str = "server.lock";
/// The name under which a later build keeps a record that is marked deleted.
/// This build only refuses a directory that holds it.
pub const RECORD_DELETED_FILE: &str = "server.json.deleted";
/// The name under which a later build marks a failed flush of the volume.
/// This build only refuses a directory that holds it.
pub const FLUSH_FAILED_FILE: &str = "flush-failed";
/// The name that a volume's server keeps in the volume's directory until it
/// has ended well. No file of a record takes it.
pub const SERVER_OPEN_FILE: &str = "server-open";
/// The name of the file in the volume's directory that a server locks for as
/// long as its process runs. No file of a record takes it. It goes only with
/// the whole directory.
pub const DEVICE_LOCK_FILE: &str = "device.lock";
/// Starts the name of the empty file that a server makes in the volume's
/// directory for a write file. No file of a record takes a name that starts
/// so.
pub const WRITE_MARK_PREFIX: &str = "write-mark-";
/// The name of the mark of the write file with the ID `write`.
pub fn write_mark_name(write: Uuid) -> String {
    format!("{WRITE_MARK_PREFIX}{write}")
}

/// The name of the empty file that says that the write file with the ID
/// `write` held nothing when it was left. It says nothing once the mark of
/// [`write_mark_name`] is there, which a server makes durable before any
/// change reaches the file.
pub fn blank_mark_name(write: Uuid) -> String {
    format!("{}-blank", write_mark_name(write))
}

/// Starts the name of the file that a fetch of a layer is writing. No file of
/// a record takes a name that starts so: a fetch removes such files.
pub const SIDE_FILE_PREFIX: &str = ".fetch-";
/// The largest record file, in bytes. Every record that passes the check
/// makes a smaller file; the test
/// `the_largest_record_that_passes_the_check_is_written_under_the_file_limit`
/// holds that.
pub const MAX_RECORD_BYTES: usize = 1 << 20;
/// The most layers that a record holds.
pub const MAX_LAYERS: usize = 255;
/// The most recovery times that a record keeps.
pub const MAX_RECOVERIES: usize = 16;
/// The longest file name, in bytes.
pub const MAX_NAME_BYTES: usize = 255;
/// The longest boot ID, volume ID and holder, in bytes.
pub const MAX_ID_BYTES: usize = 128;
/// The longest key, in bytes.
pub const MAX_TEXT_BYTES: usize = 1024;
/// The length of a digest, in bytes: a SHA-256 in lower-case hex.
pub const DIGEST_HEX_BYTES: usize = 64;

/// What the record file holds, without its format version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// The boot of the host under which the record was written, given by
    /// the caller. A record of another boot describes a device that is gone.
    pub boot_id: String,
    /// The volume that is served.
    pub volume_id: String,
    /// The one that the volume is served to, as the caller names it. The
    /// record stores it and never changes it.
    pub holder: String,
    /// The volume's bind counter, given by the caller. With the volume ID
    /// and the owner tag it says whose record this is.
    pub bind_counter: u64,
    /// The version of the volume's list of layers that this record's layers
    /// rest on. The caller raises it; it never goes down.
    pub list_version: u64,
    /// A counter that the caller gives at the create. The record stores it
    /// and never changes it.
    pub node_counter: u64,
    /// The sealed layers, oldest first.
    pub layers: Vec<Layer>,
    /// The file that takes the volume's writes.
    pub write: WriteFile,
    /// The ID of the device that serves the volume.
    pub device_id: u32,
    /// The tag that the owner of the device gave it.
    pub owner_tag: u64,
    /// How far the serving is.
    pub phase: Phase,
    /// Whether the volume is at rest: its last writer is gone, the sync of
    /// the device ended well after that, and the write file took no write
    /// since the last seal and takes none again. This crate can check none
    /// of the three; the caller must have seen all of them. An empty write
    /// file is no proof. The file leaves the field out when it is false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub at_rest: bool,
    /// The times of the last recoveries in milliseconds since boot, oldest
    /// first, given by the caller.
    pub recoveries: Vec<u64>,
}

/// One sealed layer of the volume. It has a key, a local file, or both.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layer {
    /// The layer's ID.
    pub id: Uuid,
    /// The layer's size, given by the caller.
    pub size: u64,
    /// The key under which the layer is stored away from the host.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The store holds the whole layer under [`Layer::key`]: it was read
    /// back with an equal length and digest. Only then is a local file of
    /// the layer a copy that can go. A key alone does not say so. Nothing in
    /// this repository sets it yet. The file leaves the field out when it is
    /// false, and a file without it reads as false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stored: bool,
    /// The layer's file in the volume's directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local: Option<LocalFile>,
    /// What the store says of the object under [`Layer::key`]. The file
    /// leaves the field out when there is none, and a file without it reads
    /// as none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object: Option<ObjectFacts>,
}

/// The facts of a layer's stored object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectFacts {
    /// The object's ETag as S3 returns it, with its quotes: 1 to
    /// [`MAX_ID_BYTES`] bytes with no control character.
    pub etag: String,
    /// The SHA-256 of the object, in the form of [`LocalFile::digest`]. When
    /// the layer has both, they are equal.
    pub sha256: String,
    /// The SHA-256 of the first `HEADER_SIZE` bytes of the layer followed by
    /// all bytes from the trailer's `index_offset` to the end of the file
    /// (index, padding, trailer block), in the same form.
    pub meta_sha256: String,
}

/// A layer's file in the volume's directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalFile {
    /// The file's name: one plain path component.
    pub file: String,
    /// The SHA-256 of the file in lower-case hex: [`DIGEST_HEX_BYTES`]
    /// characters, each one of `0-9` or `a-f`. The crate checks this form
    /// and gives the digest no other meaning.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

/// The file that takes the volume's writes, with its index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteFile {
    /// The ID that the file has as a layer once it is sealed.
    pub id: Uuid,
    /// The last sealed layer; absent when the volume has no layer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<Uuid>,
    /// The name of the data file in the volume's directory.
    pub data: String,
    /// The name of the index file in the volume's directory.
    pub index: String,
}

/// How far the serving of the volume is. A phase moves forward only, and
/// [`Phase::Failed`] is final. Only [`RecordDir::replace`] starts again, with
/// the record of a new attach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// The device is being set up.
    Starting,
    /// The device takes reads and writes.
    Serving,
    /// The device is being taken down.
    Stopping,
    /// The serving ended and will not be tried again.
    Failed(FailReason),
}

impl Phase {
    /// Whether a record in this phase can move to `next`: only to a later
    /// phase. No phase is later than a failed one, with any reason.
    pub fn can_move_to(self, next: Self) -> bool {
        self.rank() < next.rank()
    }

    /// Whether the write file of a record in this phase may still become a
    /// layer. The write file of a volume that failed never becomes a layer;
    /// its files stay on the disk. A record at rest takes no seal either,
    /// which its phase does not say.
    pub fn can_seal_write_file(self) -> bool {
        !matches!(self, Self::Failed(_))
    }

    fn rank(self) -> u8 {
        match self {
            Self::Starting => 0,
            Self::Serving => 1,
            Self::Stopping => 2,
            Self::Failed(_) => 3,
        }
    }
}

/// Why the serving failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailReason {
    /// Every allowed recovery was used.
    TriesUsedUp,
    /// The device belongs to another owner.
    NotOurs,
    /// A flush failed.
    FlushFailed,
}

/// The rule of [`Record::check`] that a record breaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// The boot ID is empty, longer than [`MAX_ID_BYTES`], or has a control
    /// character; NUL is one.
    BootId,
    /// The volume ID is empty, longer than [`MAX_ID_BYTES`], or has a
    /// control character.
    VolumeId,
    /// The holder is empty, longer than [`MAX_ID_BYTES`], or has a control
    /// character.
    Holder,
    /// There are more than [`MAX_LAYERS`] layers.
    LayerCount,
    /// There are more than [`MAX_RECOVERIES`] recovery times.
    RecoveryCount,
    /// A layer has neither a key nor a local file.
    LayerSource,
    /// A key is empty, longer than [`MAX_TEXT_BYTES`], or has a control
    /// character.
    Key,
    /// A layer has the facts of an object and no key.
    ObjectNoKey,
    /// A layer is [`Layer::stored`] and has no key.
    StoredNoKey,
    /// A layer is [`Layer::stored`] and has no digest, of its local file or
    /// of its object.
    StoredNoDigest,
    /// An ETag is empty, longer than [`MAX_ID_BYTES`], or has a control
    /// character.
    Etag,
    /// A digest is not [`DIGEST_HEX_BYTES`] characters, each one of `0-9`
    /// or `a-f`.
    Digest,
    /// The digest of a layer's local file and the `sha256` of its object
    /// differ. They are the digests of the same bytes.
    DigestsDiffer,
    /// Two layers have one ID, or the write file has the ID of a layer.
    IdRepeated,
    /// The write file's parent is not the last layer, or there is a parent
    /// and no layer.
    WriteParent,
    /// A file name is one that [`may_name_file`] refuses.
    Name,
    /// Two files of the record have one name, in any case of its letters.
    NameRepeated,
    /// The record is at rest in another phase than [`Phase::Stopping`].
    RestPhase,
}

impl Record {
    /// Checks every rule of a record. The crate runs it on each record that
    /// it reads and on each one before it writes it.
    pub fn check(&self) -> Result<(), Check> {
        if !is_text(&self.boot_id, MAX_ID_BYTES) {
            return Err(Check::BootId);
        }
        if !is_text(&self.volume_id, MAX_ID_BYTES) {
            return Err(Check::VolumeId);
        }
        if !is_text(&self.holder, MAX_ID_BYTES) {
            return Err(Check::Holder);
        }
        if self.layers.len() > MAX_LAYERS {
            return Err(Check::LayerCount);
        }
        if self.recoveries.len() > MAX_RECOVERIES {
            return Err(Check::RecoveryCount);
        }
        if self.at_rest && self.phase != Phase::Stopping {
            return Err(Check::RestPhase);
        }
        let mut ids = BTreeSet::new();
        let mut names = BTreeSet::new();
        for layer in &self.layers {
            if layer.key.is_none() && layer.local.is_none() {
                return Err(Check::LayerSource);
            }
            layer.check_stored()?;
            if !layer.key.as_deref().is_none_or(is_long_text) {
                return Err(Check::Key);
            }
            if let Some(object) = &layer.object {
                if layer.key.is_none() {
                    return Err(Check::ObjectNoKey);
                }
                if !is_text(&object.etag, MAX_ID_BYTES) {
                    return Err(Check::Etag);
                }
                if !is_digest(&object.sha256) || !is_digest(&object.meta_sha256) {
                    return Err(Check::Digest);
                }
            }
            if !ids.insert(layer.id) {
                return Err(Check::IdRepeated);
            }
            if let Some(local) = &layer.local {
                if !local.digest.as_deref().is_none_or(is_digest) {
                    return Err(Check::Digest);
                }
                let object = layer.object.as_ref().map(|object| &object.sha256);
                if local
                    .digest
                    .as_ref()
                    .zip(object)
                    .is_some_and(|(a, b)| a != b)
                {
                    return Err(Check::DigestsDiffer);
                }
                take_name(&mut names, &local.file, Some(layer.id))?;
            }
        }
        if !ids.insert(self.write.id) {
            return Err(Check::IdRepeated);
        }
        if self.write.parent != self.layers.last().map(|layer| layer.id) {
            return Err(Check::WriteParent);
        }
        take_name(&mut names, &self.write.data, None)?;
        take_name(&mut names, &self.write.index, None)
    }
}

impl Layer {
    /// A layer that is [`Layer::stored`] says under which key, and a digest.
    fn check_stored(&self) -> Result<(), Check> {
        if !self.stored {
            return Ok(());
        }
        if self.key.is_none() {
            return Err(Check::StoredNoKey);
        }
        let local = self.local.as_ref();
        if self.object.is_none() && local.is_none_or(|local| local.digest.is_none()) {
            return Err(Check::StoredNoDigest);
        }
        Ok(())
    }
}

fn is_text(text: &str, max_bytes: usize) -> bool {
    (1..=max_bytes).contains(&text.len()) && !text.chars().any(char::is_control)
}

fn is_long_text(text: &str) -> bool {
    is_text(text, MAX_TEXT_BYTES)
}

// A digest is a SHA-256 in lower-case hex. Only this form is checked.
fn is_digest(text: &str) -> bool {
    let is_hex = |byte: u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
    text.len() == DIGEST_HEX_BYTES && text.bytes().all(is_hex)
}

/// The name of the file of a layer that has no local file yet: `layer-` and
/// the layer's ID.
pub fn layer_file_name(id: Uuid) -> String {
    format!("layer-{id}")
}

/// Whether a record may give a file the name `name`. `layer` is the ID of the
/// layer whose file it is, and `None` for a write file.
///
/// The name is one plain path component of at most [`MAX_NAME_BYTES`] bytes
/// with no control character, so it stays in the volume's directory. It is no
/// name of this crate or of a server, and it does not start with
/// [`SIDE_FILE_PREFIX`] or [`WRITE_MARK_PREFIX`]. A name in the form of
/// [`layer_file_name`] is only for the layer with that ID. All of this holds
/// in any case of the ASCII letters: a directory that folds case takes such
/// names for one file.
pub fn may_name_file(name: &str, layer: Option<Uuid>) -> bool {
    let folded = name.to_ascii_lowercase();
    let own = [
        RECORD_FILE,
        RECORD_DELETED_FILE,
        PENDING_FILE,
        LOCK_FILE,
        FLUSH_FAILED_FILE,
        SERVER_OPEN_FILE,
        DEVICE_LOCK_FILE,
    ]
    .contains(&folded.as_str())
        || folded.starts_with(WRITE_MARK_PREFIX)
        || folded.starts_with(SIDE_FILE_PREFIX);
    let of_another_layer = folded
        .strip_prefix("layer-")
        .and_then(|id| Uuid::parse_str(id).ok())
        .is_some_and(|id| folded == layer_file_name(id) && Some(id) != layer);
    is_text(name, MAX_NAME_BYTES)
        && !name.contains('/')
        && name != "."
        && name != ".."
        && !own
        && !of_another_layer
}

fn take_name(names: &mut BTreeSet<String>, name: &str, layer: Option<Uuid>) -> Result<(), Check> {
    if !may_name_file(name, layer) {
        return Err(Check::Name);
    }
    if !names.insert(name.to_ascii_lowercase()) {
        return Err(Check::NameRepeated);
    }
    Ok(())
}

/// How a record file that is not a record is wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Malformed {
    /// The file ends before the record does. An empty file is one.
    Cut,
    /// The file is not JSON, or a field is absent or repeated, or its value
    /// has the wrong type or is out of the range of its number.
    Parse,
    /// The file is the JSON of a record, but not the bytes that this crate
    /// writes for that record.
    OtherBytes,
}

/// Why a call on a [`RecordDir`] failed. No variant carries text of the file
/// or of the caller; some carry a number or a phase.
#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    /// The directory, or a component of its path, does not exist.
    #[error("the directory does not exist")]
    NoDirectory,
    /// The path names something that is not a directory; a symlink to a
    /// directory is not one.
    #[error("the path is not a directory")]
    NotADirectory,
    /// The named file of this crate is a symlink, a directory, or another
    /// thing that can be opened and is not a regular file, such as a FIFO.
    /// A thing that cannot be opened, such as a socket, is
    /// [`RecordError::Io`].
    #[error("{0} in the directory is not a regular file")]
    NotAFile(&'static str),
    /// The record file is larger than [`MAX_RECORD_BYTES`]. A file of that
    /// size is not parsed.
    #[error("the record is larger than {MAX_RECORD_BYTES} bytes")]
    TooLarge,
    /// The file is not a record.
    #[error("the record file is malformed: {0:?}")]
    Malformed(Malformed),
    /// The file has another format version. A version that is not a whole
    /// number from 0 to `u64::MAX` is [`Malformed::Parse`].
    #[error("the record file has format version {found}, not {FORMAT_VERSION}")]
    UnsupportedVersion {
        /// The version in the file.
        found: u64,
    },
    /// The record was written under another boot of the host.
    #[error("the record is of another boot")]
    OtherBoot,
    /// The record breaks a rule of [`Record::check`].
    #[error("the record breaks a rule: {0:?}")]
    Invalid(Check),
    /// The directory holds another record than the one to create.
    #[error("another record is there")]
    Exists,
    /// The directory holds [`RECORD_DELETED_FILE`]: the record there is
    /// marked deleted.
    #[error("the record is marked deleted")]
    Deleted,
    /// The directory holds [`FLUSH_FAILED_FILE`]: a flush of the volume
    /// failed, and writes may be lost.
    #[error("the mark of a failed flush is there")]
    FlushFailedMark,
    /// The directory holds no record to change.
    #[error("no record is there")]
    NoRecord,
    /// The record is of another volume.
    #[error("the record is of another volume")]
    OtherVolume,
    /// The record is of another bind of the volume.
    #[error("the record is of another bind counter")]
    OtherBind,
    /// The record is of another owner.
    #[error("the record is of another owner tag")]
    OtherOwner,
    /// The phase does not move that way.
    #[error("the phase does not move from {from:?} to {to:?}")]
    PhaseMove {
        /// The phase in the record.
        from: Phase,
        /// The phase that was asked for.
        to: Phase,
    },
    /// The volume failed, so the call is refused.
    #[error("the volume failed: {0:?}")]
    VolumeFailed(FailReason),
    /// The record to replace is not at rest.
    #[error("the record is not at rest, in phase {phase:?}")]
    NotAtRest {
        /// The phase in the record.
        phase: Phase,
    },
    /// A record at rest takes no seal.
    #[error("the record is at rest")]
    AtRest,
    /// The record of a new attach is not in phase starting, is at rest, or
    /// has recovery times.
    #[error("the new record is not a new start")]
    NotANewStart,
    /// The record of a new attach has the owner tag of the old one.
    #[error("the new record has the old owner tag")]
    SameOwnerTag,
    /// The bind counter does not go down.
    #[error("the bind counter does not go down from {stored} to {asked}")]
    BindCounterLower {
        /// The bind counter in the record.
        stored: u64,
        /// The bind counter that was asked for.
        asked: u64,
    },
    /// The node counter does not go down.
    #[error("the node counter does not go down from {stored} to {asked}")]
    NodeCounterLower {
        /// The node counter in the record.
        stored: u64,
        /// The node counter that was asked for.
        asked: u64,
    },
    /// Another holder needs a higher bind counter.
    #[error("another holder with the same bind counter")]
    OtherHolder,
    /// The new write file has the ID or a file name that the old record
    /// uses, a layer has the ID of the old write file, or a layer is given a file name that the old record uses for
    /// something else.
    #[error("an ID or a file name of the old record is used again")]
    UsedAgain,
    /// The list lacks a layer of the old record that has a local file and is
    /// not [`Layer::stored`]: the file can be the only copy.
    #[error("the list lacks a local layer that is not stored")]
    ListDropsUnstoredLayer,
    /// The list has two layers of the old record in another order.
    #[error("the list has layers of the record in another order")]
    ListTurnsLayers,
    /// With the list version of the old record, the layers are not the same
    /// IDs in the same order.
    #[error("another list of layers with the same list version")]
    OtherList,
    /// The new list does not hold the last layer of the old record.
    #[error("the list lacks the last layer of the record")]
    ListLacksLayer,
    /// A listed layer says another size, key, file or digest than the old
    /// record says for that layer.
    #[error("a listed layer differs from the one in the record")]
    LayerDiffers,
    /// The list version does not go down.
    #[error("the list version does not go down from {stored} to {asked}")]
    ListVersionLower {
        /// The list version in the record.
        stored: u64,
        /// The list version that was asked for.
        asked: u64,
    },
    /// The seal expects another write file than the record has.
    #[error("the record has another write file")]
    NotTheWriteFile,
    /// The sealed layer does not have the ID of the write file that the
    /// seal expects.
    #[error("the sealed layer has another ID than the expected write file")]
    SealedLayerId,
    /// The record has [`MAX_LAYERS`] layers and takes no more.
    #[error("the record has {MAX_LAYERS} layers")]
    LayersFull,
    /// A system call on the directory or one of its files failed.
    #[error("record file I/O")]
    Io(#[from] io::Error),
    /// Writing the new record failed. Unless the step is the directory
    /// sync, the old record is still there.
    #[error("write the record")]
    Store(#[from] AtomicWriteError<io::Error>),
}

/// Who had the record that a replace wrote over. It is kept beside the
/// record: a repeat of that replace compares it. The file has both fields, or
/// neither when no replace wrote the record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Replaced {
    owner_tag: u64,
    bind_counter: u64,
}

#[derive(Serialize)]
struct Versioned<'a> {
    version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    replaced_owner_tag: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replaced_bind_counter: Option<u64>,
    #[serde(flatten)]
    record: &'a Record,
}

#[derive(Deserialize)]
struct Version {
    version: u64,
    // With a flattened field serde takes a map only. Without it, an array
    // of one number would be a version.
    #[serde(flatten)]
    _rest: IgnoredAny,
}

/// The fields of this version beside the record. They are read only after the
/// version is accepted.
#[derive(Deserialize)]
struct Beside {
    replaced_owner_tag: Option<u64>,
    replaced_bind_counter: Option<u64>,
}

/// The bytes of the record file for a record that passes the check.
fn encode(record: &Record) -> Result<Vec<u8>, RecordError> {
    encode_after(record, None)
}

/// [`encode`] for a record that a replace wrote over the one of `replaced`.
fn encode_after(record: &Record, replaced: Option<Replaced>) -> Result<Vec<u8>, RecordError> {
    record.check().map_err(RecordError::Invalid)?;
    file_bytes(record, replaced)
}

#[cfg(test)]
fn to_bytes(record: &Record) -> Result<Vec<u8>, RecordError> {
    file_bytes(record, None)
}

fn file_bytes(record: &Record, replaced: Option<Replaced>) -> Result<Vec<u8>, RecordError> {
    let versioned = Versioned {
        version: FORMAT_VERSION,
        replaced_owner_tag: replaced.map(|replaced| replaced.owner_tag),
        replaced_bind_counter: replaced.map(|replaced| replaced.bind_counter),
        record,
    };
    Ok(serde_json::to_vec(&versioned).map_err(io::Error::from)?)
}

/// The record that the bytes of a record file hold.
fn decode(bytes: &[u8]) -> Result<Record, RecordError> {
    decode_after(bytes).map(|(record, _)| record)
}

/// [`decode`], with what the file keeps beside the record.
fn decode_after(bytes: &[u8]) -> Result<(Record, Option<Replaced>), RecordError> {
    // The version comes first: a later format may hold anything else.
    let Version { version, .. } = serde_json::from_slice(bytes).map_err(malformed)?;
    if version != u64::from(FORMAT_VERSION) {
        return Err(RecordError::UnsupportedVersion { found: version });
    }
    let record: Record = serde_json::from_slice(bytes).map_err(malformed)?;
    record.check().map_err(RecordError::Invalid)?;
    let beside: Beside = serde_json::from_slice(bytes).map_err(malformed)?;
    // One field without the other is not written again, so the file is
    // refused below.
    let replaced = beside
        .replaced_owner_tag
        .zip(beside.replaced_bind_counter)
        .map(|(owner_tag, bind_counter)| Replaced {
            owner_tag,
            bind_counter,
        });
    // Serde takes more than one text for a record. Only the one that this
    // crate writes is a record file, so equal records have equal files.
    if file_bytes(&record, replaced)? != bytes {
        return Err(RecordError::Malformed(Malformed::OtherBytes));
    }
    Ok((record, replaced))
}

// Only the class of the error is kept: its text can quote the file.
fn malformed(error: serde_json::Error) -> RecordError {
    use serde_json::error::Category;
    RecordError::Malformed(match error.classify() {
        Category::Eof => Malformed::Cut,
        Category::Syntax | Category::Data | Category::Io => Malformed::Parse,
    })
}
