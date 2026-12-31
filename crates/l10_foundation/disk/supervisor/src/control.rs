//! The call to the ublk-mgr program of one volume, and the serving side of
//! the same protocol.
//!
//! The protocol runs on a Unix stream socket. A peer connects, sends one
//! request and reads one answer; each is one line of JSON that ends with a
//! newline and is at most [`MAX_MESSAGE_BYTES`] long.
//!
//! ```text
//! {"version":1,"verb":"health"}
//! {"version":1,"answer":"health","phase":"serving","device_id":7,"owner_tag":9}
//! ```
//!
//! A program outlives the process that started it, so a new caller talks
//! to an old program and an old caller to a new one. These rules keep that
//! safe:
//!
//! - The serving side passes over a field that it does not know in a
//!   request, and the calling side one in an answer.
//! - A verb that the serving side does not know gets the answer
//!   [`Refusal::UnknownVerb`]; the socket is not just closed.
//! - A kind of answer, a phase or a refusal that the calling side does not
//!   know is [`ControlError::OtherAnswer`].
//! - [`PROTOCOL_VERSION`] changes only for a change that is not an
//!   addition. A line of another version is refused by name.

use std::io;
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use pplx_space_disk_record::{WriteFile, may_name_file};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod files;
mod socket;
#[cfg(test)]
mod tests;

pub use files::{
    FilesError, MAX_FILES, MAX_FILES_PER_SEND, Received, TakeFiles, call_with_files, receive_end,
    receive_line, send_with_files, serve_files,
};
pub use socket::{
    ControlHandler, IsServer, ServeOptions, ServerControl, SocketControl, bind_control,
    refuse_passed_files, serve_control,
};

/// The version of the protocol that this crate speaks.
pub const PROTOCOL_VERSION: u32 = 1;
/// The longest line of a request or an answer, in bytes, with its newline.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024;
/// The longest reason of a failed phase, in bytes.
pub const MAX_REASON_BYTES: usize = 512;
/// The default of [`ServeOptions::request_limit`].
pub const DEFAULT_REQUEST_LIMIT: Duration = Duration::from_secs(10);
/// The default of [`ServeOptions::max_peers`].
pub const DEFAULT_MAX_PEERS: usize = 16;
/// The mode of a control socket that [`bind_control`] makes.
pub const SOCKET_MODE: u32 = 0o600;

/// What a caller asks of a program.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Request {
    /// How the program is.
    Health,
    /// End the serving.
    Stop,
    /// Come to rest: take no further write into the write file.
    ///
    /// A program answers [`Answer::Resting`] only if all three hold: it let
    /// no write in since the last seal, no mapping is in the write file, and
    /// the append end is where the creation of the file left it. The check
    /// and the end of the writes are one act: once it answers resting, it
    /// lets no later write in, for good. There is one object for each write
    /// file in the process, and the file is not opened a second time. After
    /// the answer no part of the program writes to the file, also not a part
    /// below the flag that refuses the writes.
    ///
    /// Else the answer is [`Answer::HoldsWrites`], and nothing changes. The
    /// caller checks none of this.
    ///
    /// A program at rest goes on answering [`Request::Health`] with the phase
    /// serving. A rest that got no mark yet is finished only then, by a
    /// repeat of the call or at the next start.
    Rest,
    /// The first request of a seal, see [`SealHold`].
    SealHold(SealHold),
    /// The second request of a seal, see [`SealSwitch`].
    SealSwitch(SealSwitch),
    /// The third request of a seal, see [`SealGoOn`].
    SealGoOn(SealGoOn),
    /// Flush the write file and say which files that was.
    ///
    /// The caller opened the write file's data and index files before it
    /// asks. The program answers [`Answer::Witness`] only after the flushes
    /// that were under way have ended, and notes a failed flush before it
    /// says anything of it.
    Witness,
    /// How many reads of the guest wait for bytes of a layer that are not on
    /// this node, verb `store_reads_waiting`.
    StoreReadsWaiting,
    /// Fail the reads of the guest that wait for bytes of a layer now, verb
    /// `fail_waiting_reads`. Later reads are served, but for one of the same
    /// bytes within a second. The guest sees an I/O error.
    FailWaitingReads,
    /// End every read that waits for a layer that is not on this disk with an
    /// error, and hold back every later one for a short time. It is sent only
    /// with proof that the VM is gone, before a clean stop syncs the device:
    /// reads that wait hold slots of the queue, and the sync needs one. A held
    /// read is served after that time, as a stop can still be refused.
    EndReads,
    /// Hold the writes of the guest that would take new blocks once
    /// `limit_bytes` such bytes are written since the start of the program.
    /// `None` lifts the limit. A held write has no end and no error. The
    /// answer is [`Answer::WritesHeld`].
    HoldWrites { limit_bytes: Option<u64> },
}

/// What a program says to [`Request::HoldWrites`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WritesHeld {
    /// The bytes of writes that took new blocks while a limit stood.
    pub taken_bytes: u64,
    /// The writes that wait for the limit to rise.
    pub waiting: u64,
}

/// What a program says to [`Request::StoreReadsWaiting`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreReadsWaiting {
    pub count: u64,
    /// How long the oldest of them has waited; 0 with none.
    pub oldest_age_ms: u64,
    /// The requests that the guest was answered with an I/O error, since this
    /// server started the device.
    pub io_errors: u64,
    /// The writes that wait for memory. They are not among `count`.
    pub writes: u64,
    /// How long the oldest of those writes has waited; 0 with none.
    pub writes_oldest_age_ms: u64,
}

/// How long one check of a write file by a witness may take.
pub const WITNESS_CHECK_LIMIT: Duration = Duration::from_secs(60);
/// How long a program flushes for [`Request::Witness`] before it answers that
/// it does not know. Longer than [`WITNESS_CHECK_LIMIT`].
pub const WITNESS_ANSWER_LIMIT: Duration = Duration::from_secs(65);
/// How long the caller of [`Request::Witness`] waits. Longer than
/// [`WITNESS_ANSWER_LIMIT`], so that the program's answer is heard.
pub const WITNESS_CALL_LIMIT: Duration = Duration::from_secs(70);

/// The device and inode numbers of a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileId {
    /// The device number.
    pub dev: u64,
    /// The inode number.
    pub ino: u64,
}

/// What a program says to [`Request::Witness`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Witnessed {
    /// The data file of the write file that the program holds open.
    pub data: Option<FileId>,
    /// The index file of the write file that the program holds open.
    pub index: Option<FileId>,
    /// As [`Health::flush_failed`], after this request's flush. Only
    /// `Some(false)` says that the flush ended well.
    pub flush_failed: Option<bool>,
    /// The data file of the record's write file that the program has held
    /// open since before its first write, and synced for this answer.
    pub kept_data: Option<FileId>,
    /// The index file, as [`Self::kept_data`].
    pub kept_index: Option<FileId>,
    /// As [`Health::server_start`]: which process answers.
    pub server_start: Option<Uuid>,
}

/// The first request of a seal, verb `seal_hold`: hold new writes, end
/// those in progress and sync the write file.
///
/// A seal is three requests, so that the caller's record can name the new
/// write file before it takes any write.
/// Each request names its seal by an ID that the caller gives. A held write
/// stays held until the caller says so: the program has no time limit that
/// refuses or releases anything. A repeated [`SealHold`] of the held seal
/// answers the same lengths, and a repeated [`SealSwitch`] of a switched
/// seal answers [`SealSwitched`] again, also after its [`SealGoOn`]. A switch
/// whose end cannot be told gets no answer. [`SealGoOn`] closes its seal ID,
/// also one that the program never saw, and a later [`SealHold`], or a first
/// [`SealSwitch`], with a closed ID is [`SealRefusal::NotHeld`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealHold {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file to seal.
    pub write: Uuid,
    /// The seal of the last save of a stop, a suspend or a drain, which the
    /// limits on the volume files do not refuse. A peer that does not know
    /// the field reads none and keeps the limits.
    #[serde(default)]
    pub last: bool,
    /// The merged layer that the seal is to put in the place of a run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<SealMergedRun>,
}

/// The answer to [`SealHold`]. Writes are held from here on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealHeld {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file to seal.
    pub write: Uuid,
    /// The length of its data file in bytes, read after its sync ended.
    pub length: u64,
    /// The length of its index file in bytes, read after its sync ended.
    pub index_length: u64,
    /// The size in bytes of the volume that the files say.
    pub virtual_size: u64,
    /// Whether the write file took a write, read after the writes were held
    /// and the sync ended. A discard and a write of zeroes are writes.
    /// `None` says nothing, and the file is then sealed. After `Some(false)`
    /// there is nothing to seal, and the caller sends [`SealGoOn`].
    pub took_write: Option<bool>,
    /// The merged layer that the program opened for the switch. A program
    /// that does not know [`SealHold::merged`] says none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<Uuid>,
}

/// The second request of a seal, verb `seal_switch`: seal the write file,
/// sync it, open the new one and stack the two. The caller sends it only
/// after its record names the new file and the length of the old one.
/// Writes stay held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealSwitch {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file to seal.
    pub write: Uuid,
    /// The write file that comes after it.
    pub coming: WriteFile,
    /// The merged layer to open the new write file on, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<SealMerged>,
}

/// The merged layer that a [`SealHold`] tells of, before the writes are held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealMergedRun {
    pub id: Uuid,
    /// The name of its file in the volume's directory.
    pub file: String,
    /// The layers that it replaces, oldest first.
    pub run: Vec<Uuid>,
    /// The length of the merged layer's file in bytes, as the record has it.
    #[serde(default)]
    pub size: u64,
    /// The lengths of the files of the layers under the run, oldest first, as
    /// the record has them.
    #[serde(default)]
    pub below: Vec<u64>,
    /// The merged layer's `meta_sha256`, as the record has it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub meta_sha256: String,
    /// That of each layer under the run, in the order of `below`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub below_meta_sha256: Vec<String>,
    /// The ids that the merged layer answers to, as the record will have them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stands_for: Vec<Uuid>,
}

/// A merged layer of a [`SealSwitch`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealMerged {
    pub id: Uuid,
    /// The name of its file in the volume's directory.
    pub file: String,
}

/// The answer to [`SealSwitch`]. It has no digest: the digest of the layer
/// is computed later, while writes run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealSwitched {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the sealed layer.
    pub write: Uuid,
    /// The ID of the write file that comes after it.
    pub coming: Uuid,
    /// The length of the sealed layer's data file in bytes.
    pub length: u64,
    /// The `meta_sha256` of the sealed layer's data file.
    pub meta_sha256: String,
    /// The merged layer that the new write file was opened on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged: Option<SealMerged>,
}

/// The third request of a seal, verb `seal_go_on`: let writes go on. Only
/// the caller sends it, also when the seal did not take place.
///
/// A go-on for a seal that the program does not hold releases no other
/// seal and answers [`SealGoingOn`] with the current write file.
///
/// After a switch it sends it only when its record says the sealed layer and
/// the new write file. After [`SealRefusal::Undone`] it first takes the
/// coming file out of its record and syncs the record: with the coming file
/// still there, a later recovery would cut the old file back to the length
/// of [`SealHeld`] and lose what was written after.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealGoOn {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file that the caller's record names. A program
    /// whose current write file is another releases nothing, leaves the seal
    /// ID open and answers with its own.
    pub write: Uuid,
}

/// The answer to [`SealGoOn`]. The seal was switched when `current` is the
/// ID of the write file that [`SealSwitch`] named as coming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealGoingOn {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file that the [`SealGoOn`] named.
    pub write: Uuid,
    /// The ID of the write file that takes writes now.
    pub current: Uuid,
}

/// Why a program did not do a request of a seal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SealRefusal {
    /// The program holds no writes for that seal: there was no
    /// [`SealHold`], or a [`SealGoOn`] closed the seal ID.
    NotHeld,
    /// Another write file, or another file to come, than the seal in
    /// progress names.
    OtherFile,
    /// The seal failed in the switch and was undone well, as when the
    /// sealed file could not be opened. The old file is the write file
    /// again, at the length of [`SealHeld`], and it is open. Writes go on
    /// with [`SealGoOn`].
    Undone,
    /// The volume failed: the seal could not be undone, as when the old
    /// file could not be set back or opened again. Writes never go on, and
    /// the files stay.
    Failed,
    /// The seal would take the node past its top of index mappings. It is an
    /// answer to [`SealHold`] alone: no write is held and the volume goes on
    /// serving. A peer that does not know the name reads it as
    /// [`ControlError::OtherAnswer`].
    OverTop,
    /// The disk has no room for another write file. It is an answer to
    /// [`SealHold`] alone: no write is held and the volume goes on serving.
    /// An older peer reads it as it reads
    /// [`SealRefusal::OverTop`].
    NoRoom,
    /// The program could not count the room on its disk. It is an answer to
    /// [`SealHold`] alone: no write is held and the volume goes on serving.
    /// An older peer reads it as
    /// [`ControlError::OtherAnswer`] and takes no save.
    RoomNotCounted,
}

/// What a program answers.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Answer {
    /// The answer to [`Request::Health`].
    Health(Health),
    /// The answer to [`Request::Stop`]: the program ends, and no device of
    /// its own stands.
    Stopped,
    /// The answer to [`Request::Stop`] of a program that serves a device: no
    /// write can land any more and the last flush has ended. The program ends
    /// once another process stopped the device, which it never does itself.
    Drained(Drained),
    /// The answer to [`Request::Rest`]: the program is at rest.
    Resting {
        /// The ID of the write file that is at rest.
        write: Uuid,
    },
    /// The answer to [`Request::Rest`]: the write file holds writes, so the
    /// program goes on as before.
    HoldsWrites,
    /// The answer to [`Request::SealHold`].
    SealHeld(SealHeld),
    /// The answer to [`Request::SealSwitch`].
    SealSwitched(SealSwitched),
    /// The answer to [`Request::SealGoOn`].
    SealGoingOn(SealGoingOn),
    /// The program did not do a request of a seal.
    SealRefused(SealRefusal),
    /// The answer to [`Request::Witness`].
    Witness(Witnessed),
    /// The answer to [`Request::StoreReadsWaiting`].
    StoreReadsWaiting(StoreReadsWaiting),
    /// The answer to [`Request::FailWaitingReads`]: how many reads it failed.
    ReadsFailed(u64),
    /// The answer to [`Request::EndReads`].
    ReadsEnded,
    /// The answer to [`Request::HoldWrites`].
    WritesHeld(WritesHeld),
    /// The request was not taken.
    Refused(Refusal),
}

/// Whether `answer` can be the one to `request`: an answer of a seal says
/// again the IDs of its request, and it is not a refusal that only another
/// request can get. The current write file of [`SealGoingOn`] can be another
/// one.
fn fits(request: &Request, answer: &Answer) -> bool {
    match (request, answer) {
        (Request::SealHold(ask), Answer::SealHeld(held)) => {
            let asked = ask.merged.as_ref().map(|merged| merged.id);
            (held.seal, held.write) == (ask.seal, ask.write)
                && (held.merged.is_none() || held.merged == asked)
        }
        (Request::SealSwitch(ask), Answer::SealSwitched(switched)) => {
            (switched.seal, switched.write, switched.coming) == (ask.seal, ask.write, ask.coming.id)
                && (switched.merged.is_none() || switched.merged == ask.merged)
        }
        (Request::SealGoOn(ask), Answer::SealGoingOn(going)) => {
            (going.seal, going.write) == (ask.seal, ask.write)
        }
        (Request::SealSwitch(_) | Request::SealGoOn(_), Answer::SealRefused(refusal)) => !matches!(
            refusal,
            SealRefusal::OverTop | SealRefusal::NoRoom | SealRefusal::RoomNotCounted
        ),
        _ => true,
    }
}

/// Why the serving side did not take a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Refusal {
    /// The serving side does not know the verb.
    UnknownVerb,
    /// The request has another version than the serving side speaks.
    Version,
    /// The request is not a line of this protocol.
    Malformed,
    /// The request is longer than [`MAX_MESSAGE_BYTES`].
    TooLarge,
}

/// What a program says to [`Control::rest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestAnswer {
    /// It is at rest, see [`Request::Rest`].
    Resting {
        /// The ID of the write file that is at rest.
        write: Uuid,
    },
    /// Its write file holds writes, and it goes on as before.
    HoldsWrites,
}

/// What a program says of itself once it has drained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Drained {
    pub device_id: u32,
    pub owner_tag: u64,
    /// As [`Health::flush_failed`], read after the last flush.
    pub flush_failed: Option<bool>,
}

/// The two answers that end a program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopAnswer {
    Stopped,
    Drained(Drained),
}

/// What a program has counted of troubles that only it sees. Each is a total
/// since the program started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    /// One for each process. A refused thread is of the whole process, so
    /// every volume that the process serves says the same count of them.
    pub process: Uuid,
    /// A word of the writes did not read, or a check of the files was open.
    pub word_unread: u64,
    /// A word or a mark that must not stay could not be removed.
    pub word_not_removed: u64,
    pub threads_refused: u64,
    /// How often the writes have come under the floor of the node's room.
    pub write_floor: u64,
    /// The open files of the whole process now, a level and not a total.
    /// `None` when it was not read, or the program is from before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_files: Option<OpenFiles>,
}

/// How many files a process has open, of how many it may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenFiles {
    pub open: u64,
    pub limit: u64,
}

/// How a program is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Health {
    /// How far the program is.
    pub phase: MgrPhase,
    /// The ID of the device that the program makes.
    pub device_id: u32,
    /// The tag that the program gave the device.
    pub owner_tag: u64,
    /// The age of the oldest request that the device has not answered, in
    /// milliseconds; `None` when it waits for none.
    pub oldest_request_age_ms: Option<u64>,
    /// The block device as the program sees it; `None` when it does not
    /// say.
    pub block: Option<BlockNumber>,
    /// The count of mappings of the volume's index; a later change reports
    /// it as a metric. `None` while the program starts.
    pub mappings: Option<u64>,
    /// The count of the sealed layers that the program's next seal would stack
    /// on. It can be more than the record lists: after a merge was adopted, the
    /// program holds the old layers until it takes the record's list. `None`:
    /// the program does not say.
    pub chain_layers: Option<u64>,
    /// Whether a flush of the volume failed in this program. `Some(false)`
    /// says that none had failed when it answered; `None` says nothing, so
    /// it is not known. A program sets it before it answers the failed
    /// flush to anyone, keeps it until it ends and says it in every phase.
    /// [`pplx_space_disk_record::FLUSH_FAILED_FILE`] is the same word on
    /// disk, for after the program.
    ///
    /// `Some(true)` says that the program has heard of a loss. `Some(false)`
    /// is not "no loss": the kernel may hold a report that no flush has asked
    /// for yet.
    pub flush_failed: Option<bool>,
    /// Whether the write file took a write since it was made. `None` says
    /// nothing, so it is not known. A program that goes on after a recovery
    /// cannot know it and says nothing.
    pub took_write: Option<bool>,
    /// Made once by each server process, the same in every phase: another
    /// value is another process. It and the four fields below are `None` when
    /// the server does not say, and then nothing is known.
    pub server_start: Option<Uuid>,
    /// Whether this process took over a device that another one served. It
    /// stays `Some(true)` when the word of the writes proves what that server
    /// wrote.
    pub took_over: Option<bool>,
    /// Whether a queue or a slot of the device failed, or a write or a flush
    /// had no end. It stays, and is set before an affected request is
    /// answered.
    pub serve_failed: Option<bool>,
    /// Whether a write was ever refused for room. It stays, and is set before
    /// that write is answered.
    pub refused_for_room: Option<bool>,
    /// Whether the writes of the disk are ended for good. It stays.
    pub at_rest: Option<bool>,
    /// Whether the end of this device has begun: its end mark for this
    /// device and tag is there, or does not read.
    pub end_begun: Option<bool>,
    /// The requests that this process answered with an error, reads, writes
    /// and flushes, each counted before its answer. A successor counts from
    /// zero: a count is compared only under the same [`Health::server_start`].
    /// `None` says nothing.
    pub io_errors: Option<u64>,
    /// Whether the guest can have lost a write. It stays, and is set before
    /// the request that lost it is answered; a server that refuses to go on
    /// with the writes of an earlier one for that reason says it too. `None`
    /// says nothing.
    pub lost: Option<bool>,
    /// `None` from a program that does not count: not known, which is not
    /// zero.
    pub counts: Option<Counts>,
}

/// The numbers of a block device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockNumber {
    /// The major number.
    pub major: u32,
    /// The minor number.
    pub minor: u32,
}

/// The reason of a failed phase with which a program says that the add of
/// its device was refused because the number has a device already. It adds
/// nothing after it said this.
pub const NUMBER_TAKEN: &str = "device number taken";

/// The reason of a server that took a device over and does not hold the
/// files that were proven for that takeover. It did not recover the device.
pub const FILES_DIFFER: &str = "not the proven files";

/// How far a program is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MgrPhase {
    /// It sets the device up.
    Starting,
    /// The device takes reads and writes.
    Serving,
    /// It takes the device down.
    Stopping,
    /// It failed, with a reason of at most [`MAX_REASON_BYTES`]. The
    /// serving side cuts a longer one.
    Failed(String),
}

/// Why a call to a program failed.
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// The socket could not be set to refuse passed files.
    #[error("the socket could not be set to refuse passed files: {0}")]
    PassRights(#[source] io::Error),
    /// The peer does not run as the owner of the socket's folder.
    #[error("the peer runs as user {peer}, and the socket's folder is of user {owner}")]
    PeerUser {
        /// The user of the peer.
        peer: u32,
        /// The owner of the folder.
        owner: u32,
    },
    /// The peer is not the process of the socket's server, or which process it
    /// is could not be told.
    #[error("the peer, process {pid:?}, is not the socket's server")]
    OtherProcess {
        /// The process of the peer.
        pid: Option<i32>,
    },
    /// The socket could not be reached.
    #[error("the socket could not be reached: {0}")]
    Connect(#[source] io::Error),
    /// The request could not be sent or the answer could not be read.
    #[error("the call broke: {0}")]
    Io(#[source] io::Error),
    /// The call took longer than its limit. It is then not known whether the
    /// program got the request, or did what it asks: a request that was sent
    /// in time is not taken back.
    #[error("no answer within the limit")]
    TimedOut,
    /// The socket was closed before a whole answer came.
    #[error("the socket was closed without an answer")]
    Closed,
    /// The request, which is then not sent, or the answer is longer than
    /// [`MAX_MESSAGE_BYTES`].
    #[error("a line of the call is longer than {MAX_MESSAGE_BYTES} bytes")]
    TooLarge,
    /// The answer is not a line of this protocol.
    #[error("the answer is malformed")]
    Malformed,
    /// The answer has another version.
    #[error("the answer has version {found}, not {PROTOCOL_VERSION}")]
    Version {
        /// The version in the answer.
        found: u64,
    },
    /// The program refused the request.
    #[error("the program refused the request: {0:?}")]
    Refused(Refusal),
    /// The answer is of a kind, a phase or a refusal that this crate does
    /// not know, or it is not the answer to the request.
    #[error("the answer is not one that fits the request")]
    OtherAnswer,
}

/// The call to the program of one volume, at its control socket.
#[async_trait]
pub trait Control: Send + Sync {
    /// Asks how the program is. The call ends within `limit`.
    async fn health(&self, socket: &Path, limit: Duration) -> Result<Health, ControlError>;
    /// Asks the program to end its serving. The call ends within `limit`.
    async fn stop(&self, socket: &Path, limit: Duration) -> Result<StopAnswer, ControlError>;
    /// Asks the program to come to rest, see [`Request::Rest`]. The call
    /// ends within `limit`. A fill that does not have this refuses it as a
    /// program that does not know the verb does.
    async fn rest(&self, socket: &Path, limit: Duration) -> Result<RestAnswer, ControlError> {
        let _ = (socket, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends the first request of a seal, see [`SealHold`]. The call ends
    /// within `limit`. A fill that does not have the three requests of a
    /// seal refuses them as a program that does not know the verb does.
    async fn seal_hold(
        &self,
        socket: &Path,
        ask: SealHold,
        limit: Duration,
    ) -> Result<Result<SealHeld, SealRefusal>, ControlError> {
        let _ = (socket, ask, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends the second request of a seal, see [`SealSwitch`].
    async fn seal_switch(
        &self,
        socket: &Path,
        ask: SealSwitch,
        limit: Duration,
    ) -> Result<Result<SealSwitched, SealRefusal>, ControlError> {
        let _ = (socket, ask, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends the third request of a seal, see [`SealGoOn`].
    async fn seal_go_on(
        &self,
        socket: &Path,
        ask: SealGoOn,
        limit: Duration,
    ) -> Result<Result<SealGoingOn, SealRefusal>, ControlError> {
        let _ = (socket, ask, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends [`Request::FailWaitingReads`].
    async fn fail_waiting_reads(
        &self,
        socket: &Path,
        limit: Duration,
    ) -> Result<u64, ControlError> {
        let _ = (socket, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends [`Request::EndReads`].
    async fn end_reads(&self, socket: &Path, limit: Duration) -> Result<(), ControlError> {
        let _ = (socket, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends [`Request::HoldWrites`].
    async fn hold_writes(
        &self,
        socket: &Path,
        limit_bytes: Option<u64>,
        limit: Duration,
    ) -> Result<WritesHeld, ControlError> {
        let _ = (socket, limit_bytes, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends [`Request::Witness`].
    async fn witness(&self, socket: &Path, limit: Duration) -> Result<Witnessed, ControlError> {
        let _ = (socket, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
    /// Sends [`Request::StoreReadsWaiting`].
    async fn store_reads_waiting(
        &self,
        socket: &Path,
        limit: Duration,
    ) -> Result<StoreReadsWaiting, ControlError> {
        let _ = (socket, limit);
        Err(ControlError::Refused(Refusal::UnknownVerb))
    }
}

/// A request as its line says it.
#[derive(Deserialize)]
struct RequestLine {
    version: u64,
    verb: String,
    // Read only for the verbs that have them, so that a verb which this
    // side does not know is refused as one, whatever its fields hold.
    seal: Option<serde_json::Value>,
    write: Option<serde_json::Value>,
    coming: Option<serde_json::Value>,
    merged: Option<serde_json::Value>,
    last: Option<serde_json::Value>,
    limit_bytes: Option<serde_json::Value>,
}

/// The `merged` field of a request, as its verb has it.
#[derive(Serialize)]
#[serde(untagged)]
enum SentMerged {
    Hold(SealMergedRun),
    Switch(SealMerged),
}

/// A request as it is written. The fields of a verb have their types here,
/// so that their order on the line does not change with the features of the
/// build.
#[derive(Serialize)]
struct SentLine {
    version: u64,
    verb: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    seal: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coming: Option<WriteFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    merged: Option<SentMerged>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_bytes: Option<u64>,
}

/// An answer as its line says it. An absent field is `None`.
#[derive(Default, Serialize, Deserialize)]
struct AnswerLine {
    version: u64,
    answer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    device_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner_tag: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_request_age_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    block: Option<BlockNumber>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mappings: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    chain_layers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    flush_failed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refusal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    meta_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    index_length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    virtual_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    took_write: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coming: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<FileId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<FileId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_data: Option<FileId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_index: Option<FileId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_start: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    took_over: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    serve_failed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refused_for_room: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    at_rest: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_age_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_begun: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    io_errors: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    merged: Option<AnsweredMerged>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lost: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    writes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    writes_oldest_age_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    counts: Option<Counts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    taken_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    waiting_writes: Option<u64>,
}

/// The `merged` field of an answer, as its answer has it.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum AnsweredMerged {
    Held(Uuid),
    Switched(SealMerged),
}

fn line(message: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    if line.len() > MAX_MESSAGE_BYTES {
        let text = "the line is too long";
        return Err(io::Error::new(io::ErrorKind::FileTooLarge, text));
    }
    Ok(line)
}

pub(crate) fn encode_request(request: Request) -> io::Result<Vec<u8>> {
    let last = matches!(&request, Request::SealHold(ask) if ask.last).then_some(true);
    let merged = match &request {
        Request::SealHold(ask) => ask.merged.clone().map(SentMerged::Hold),
        Request::SealSwitch(ask) => ask.merged.clone().map(SentMerged::Switch),
        _ => None,
    };
    let limit_bytes = match &request {
        Request::HoldWrites { limit_bytes } => *limit_bytes,
        _ => None,
    };
    let (verb, seal, write, coming) = match request {
        Request::Health => ("health", None, None, None),
        Request::Stop => ("stop", None, None, None),
        Request::Rest => ("rest", None, None, None),
        Request::SealHold(ask) => ("seal_hold", Some(ask.seal), Some(ask.write), None),
        Request::SealSwitch(ask) => (
            "seal_switch",
            Some(ask.seal),
            Some(ask.write),
            Some(ask.coming),
        ),
        Request::SealGoOn(ask) => ("seal_go_on", Some(ask.seal), Some(ask.write), None),
        Request::Witness => ("witness", None, None, None),
        Request::StoreReadsWaiting => ("store_reads_waiting", None, None, None),
        Request::FailWaitingReads => ("fail_waiting_reads", None, None, None),
        Request::EndReads => ("end_reads", None, None, None),
        Request::HoldWrites { .. } => ("hold_writes", None, None, None),
    };
    line(&SentLine {
        version: PROTOCOL_VERSION.into(),
        verb,
        seal,
        write,
        coming,
        merged,
        last,
        limit_bytes,
    })
}

/// The request of a line. The names of files in it go to the file system, so
/// each is one that a record can give the file, see [`may_name_file`].
pub(crate) fn decode_request(line: &[u8]) -> Result<Request, Refusal> {
    let request = read_request(line)?;
    let may_be = match &request {
        Request::SealHold(ask) => ask
            .merged
            .as_ref()
            .is_none_or(|merged| may_name_file(&merged.file, Some(merged.id))),
        Request::SealSwitch(ask) => {
            let WriteFile { data, index, .. } = &ask.coming;
            may_name_file(data, None)
                && may_name_file(index, None)
                && !data.eq_ignore_ascii_case(index)
                && ask
                    .merged
                    .as_ref()
                    .is_none_or(|merged| may_name_file(&merged.file, Some(merged.id)))
        }
        _ => true,
    };
    may_be.then_some(request).ok_or(Refusal::Malformed)
}

fn read_request(line: &[u8]) -> Result<Request, Refusal> {
    let line: RequestLine = serde_json::from_slice(line).map_err(|_| Refusal::Malformed)?;
    if line.version != u64::from(PROTOCOL_VERSION) {
        return Err(Refusal::Version);
    }
    let (seal, write) = (line.seal, line.write);
    match line.verb.as_str() {
        "health" => Ok(Request::Health),
        "stop" => Ok(Request::Stop),
        "rest" => Ok(Request::Rest),
        "seal_hold" => Ok(Request::SealHold(SealHold {
            seal: field(seal)?,
            write: field(write)?,
            last: match line.last {
                None => false,
                last => field(last)?,
            },
            merged: match line.merged {
                None => None,
                merged => Some(field(merged)?),
            },
        })),
        "seal_switch" => Ok(Request::SealSwitch(SealSwitch {
            seal: field(seal)?,
            write: field(write)?,
            coming: field(line.coming)?,
            merged: match line.merged {
                None => None,
                merged => Some(field(merged)?),
            },
        })),
        "seal_go_on" => Ok(Request::SealGoOn(SealGoOn {
            seal: field(seal)?,
            write: field(write)?,
        })),
        "witness" => Ok(Request::Witness),
        "store_reads_waiting" => Ok(Request::StoreReadsWaiting),
        "fail_waiting_reads" => Ok(Request::FailWaitingReads),
        "end_reads" => Ok(Request::EndReads),
        "hold_writes" => Ok(Request::HoldWrites {
            limit_bytes: match line.limit_bytes {
                None => None,
                limit => Some(field(limit)?),
            },
        }),
        _ => Err(Refusal::UnknownVerb),
    }
}

/// A field that the verb of a request needs.
fn field<T: DeserializeOwned>(value: Option<serde_json::Value>) -> Result<T, Refusal> {
    let value = value.ok_or(Refusal::Malformed)?;
    serde_json::from_value(value).map_err(|_| Refusal::Malformed)
}

/// The longest start of `reason` that fits [`MAX_REASON_BYTES`] and ends
/// between two characters.
fn cut(reason: &str) -> &str {
    let mut end = reason.len().min(MAX_REASON_BYTES);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason.get(..end).unwrap_or_default()
}

pub(crate) fn encode_answer(answer: &Answer) -> io::Result<Vec<u8>> {
    let mut out = AnswerLine {
        version: PROTOCOL_VERSION.into(),
        ..AnswerLine::default()
    };
    match answer {
        Answer::Health(health) => {
            let (phase, reason) = match &health.phase {
                MgrPhase::Starting => ("starting", None),
                MgrPhase::Serving => ("serving", None),
                MgrPhase::Stopping => ("stopping", None),
                MgrPhase::Failed(reason) => ("failed", Some(cut(reason).to_owned())),
            };
            out.answer = "health".into();
            out.phase = Some(phase.into());
            out.reason = reason;
            out.device_id = Some(health.device_id);
            out.owner_tag = Some(health.owner_tag);
            out.oldest_request_age_ms = health.oldest_request_age_ms;
            out.block = health.block;
            out.mappings = health.mappings;
            out.chain_layers = health.chain_layers;
            out.flush_failed = health.flush_failed;
            out.took_write = health.took_write;
            out.server_start = health.server_start;
            out.took_over = health.took_over;
            out.serve_failed = health.serve_failed;
            out.refused_for_room = health.refused_for_room;
            out.at_rest = health.at_rest;
            out.end_begun = health.end_begun;
            out.io_errors = health.io_errors;
            out.lost = health.lost;
            out.counts = health.counts;
        }
        Answer::Stopped => out.answer = "stopped".into(),
        Answer::Drained(drained) => {
            out.answer = "drained".into();
            out.device_id = Some(drained.device_id);
            out.owner_tag = Some(drained.owner_tag);
            out.flush_failed = drained.flush_failed;
        }
        Answer::Resting { write } => {
            out.answer = "resting".into();
            out.write = Some(write.to_string());
        }
        Answer::HoldsWrites => out.answer = "holds_writes".into(),
        Answer::ReadsEnded => out.answer = "reads_ended".into(),
        Answer::WritesHeld(held) => {
            out.answer = "writes_held".into();
            out.taken_bytes = Some(held.taken_bytes);
            out.waiting_writes = Some(held.waiting);
        }
        Answer::SealHeld(held) => {
            out.answer = "seal_held".into();
            out.seal = Some(held.seal.to_string());
            out.write = Some(held.write.to_string());
            out.length = Some(held.length);
            out.index_length = Some(held.index_length);
            out.virtual_size = Some(held.virtual_size);
            out.took_write = held.took_write;
            out.merged = held.merged.map(AnsweredMerged::Held);
        }
        Answer::SealSwitched(switched) => {
            out.answer = "seal_switched".into();
            out.seal = Some(switched.seal.to_string());
            out.write = Some(switched.write.to_string());
            out.coming = Some(switched.coming.to_string());
            out.length = Some(switched.length);
            out.meta_sha256 = Some(switched.meta_sha256.clone());
            out.merged = switched.merged.clone().map(AnsweredMerged::Switched);
        }
        Answer::SealGoingOn(going) => {
            out.answer = "seal_going_on".into();
            out.seal = Some(going.seal.to_string());
            out.write = Some(going.write.to_string());
            out.current = Some(going.current.to_string());
        }
        Answer::Witness(witnessed) => {
            out.answer = "witness".into();
            out.data = witnessed.data;
            out.index = witnessed.index;
            out.flush_failed = witnessed.flush_failed;
            out.kept_data = witnessed.kept_data;
            out.kept_index = witnessed.kept_index;
            out.server_start = witnessed.server_start;
        }
        Answer::StoreReadsWaiting(waiting) => {
            out.answer = "store_reads_waiting".into();
            out.count = Some(waiting.count);
            out.oldest_age_ms = Some(waiting.oldest_age_ms);
            out.io_errors = Some(waiting.io_errors);
            out.writes = Some(waiting.writes);
            out.writes_oldest_age_ms = Some(waiting.writes_oldest_age_ms);
        }
        Answer::ReadsFailed(count) => {
            out.answer = "reads_failed".into();
            out.count = Some(*count);
        }
        Answer::SealRefused(refusal) => {
            let name = match refusal {
                SealRefusal::NotHeld => "not_held",
                SealRefusal::OtherFile => "other_file",
                SealRefusal::Undone => "undone",
                SealRefusal::Failed => "failed",
                SealRefusal::OverTop => "over_top",
                SealRefusal::NoRoom => "no_room",
                SealRefusal::RoomNotCounted => "room_not_counted",
            };
            out.answer = "seal_refused".into();
            out.refusal = Some(name.into());
        }
        Answer::Refused(refusal) => {
            let name = match refusal {
                Refusal::UnknownVerb => "unknown_verb",
                Refusal::Version => "version",
                Refusal::Malformed => "malformed",
                Refusal::TooLarge => "too_large",
            };
            out.answer = "refused".into();
            out.refusal = Some(name.into());
        }
    }
    line(&out)
}

pub(crate) fn decode_answer(line: &[u8]) -> Result<Answer, ControlError> {
    let line: AnswerLine = serde_json::from_slice(line).map_err(|_| ControlError::Malformed)?;
    if line.version != u64::from(PROTOCOL_VERSION) {
        return Err(ControlError::Version {
            found: line.version,
        });
    }
    match line.answer.as_str() {
        "health" => decode_health(line).map(Answer::Health),
        "stopped" => Ok(Answer::Stopped),
        "drained" => match (line.device_id, line.owner_tag) {
            (Some(device_id), Some(owner_tag)) => Ok(Answer::Drained(Drained {
                device_id,
                owner_tag,
                flush_failed: line.flush_failed,
            })),
            _ => Err(ControlError::OtherAnswer),
        },
        "resting" => line
            .write
            .and_then(|write| Uuid::parse_str(&write).ok())
            .map(|write| Answer::Resting { write })
            .ok_or(ControlError::Malformed),
        "holds_writes" => Ok(Answer::HoldsWrites),
        "reads_ended" => Ok(Answer::ReadsEnded),
        "writes_held" => Ok(Answer::WritesHeld(WritesHeld {
            taken_bytes: line.taken_bytes.ok_or(ControlError::Malformed)?,
            waiting: line.waiting_writes.ok_or(ControlError::Malformed)?,
        })),
        "seal_held" => Ok(Answer::SealHeld(SealHeld {
            seal: id(line.seal)?,
            write: id(line.write)?,
            length: line.length.ok_or(ControlError::Malformed)?,
            index_length: line.index_length.ok_or(ControlError::Malformed)?,
            virtual_size: line.virtual_size.ok_or(ControlError::Malformed)?,
            took_write: line.took_write,
            merged: match line.merged {
                None => None,
                Some(AnsweredMerged::Held(id)) => Some(id),
                Some(AnsweredMerged::Switched(_)) => return Err(ControlError::Malformed),
            },
        })),
        "seal_switched" => Ok(Answer::SealSwitched(SealSwitched {
            seal: id(line.seal)?,
            write: id(line.write)?,
            coming: id(line.coming)?,
            length: line.length.ok_or(ControlError::Malformed)?,
            meta_sha256: line.meta_sha256.ok_or(ControlError::Malformed)?,
            merged: match line.merged {
                None => None,
                Some(AnsweredMerged::Switched(merged)) => Some(merged),
                Some(AnsweredMerged::Held(_)) => return Err(ControlError::Malformed),
            },
        })),
        "seal_going_on" => Ok(Answer::SealGoingOn(SealGoingOn {
            seal: id(line.seal)?,
            write: id(line.write)?,
            current: id(line.current)?,
        })),
        "witness" => Ok(Answer::Witness(Witnessed {
            data: line.data,
            index: line.index,
            flush_failed: line.flush_failed,
            kept_data: line.kept_data,
            kept_index: line.kept_index,
            server_start: line.server_start,
        })),
        "store_reads_waiting" => match (line.count, line.oldest_age_ms) {
            (Some(count), Some(oldest_age_ms)) => {
                Ok(Answer::StoreReadsWaiting(StoreReadsWaiting {
                    count,
                    oldest_age_ms,
                    io_errors: line.io_errors.unwrap_or(0),
                    writes: line.writes.unwrap_or(0),
                    writes_oldest_age_ms: line.writes_oldest_age_ms.unwrap_or(0),
                }))
            }
            _ => Err(ControlError::Malformed),
        },
        "reads_failed" => line
            .count
            .map(Answer::ReadsFailed)
            .ok_or(ControlError::Malformed),
        "seal_refused" => match line.refusal.as_deref() {
            Some("not_held") => Ok(Answer::SealRefused(SealRefusal::NotHeld)),
            Some("other_file") => Ok(Answer::SealRefused(SealRefusal::OtherFile)),
            Some("undone") => Ok(Answer::SealRefused(SealRefusal::Undone)),
            Some("failed") => Ok(Answer::SealRefused(SealRefusal::Failed)),
            Some("over_top") => Ok(Answer::SealRefused(SealRefusal::OverTop)),
            Some("no_room") => Ok(Answer::SealRefused(SealRefusal::NoRoom)),
            Some("room_not_counted") => Ok(Answer::SealRefused(SealRefusal::RoomNotCounted)),
            Some(_) => Err(ControlError::OtherAnswer),
            None => Err(ControlError::Malformed),
        },
        "refused" => match line.refusal.as_deref() {
            Some("unknown_verb") => Ok(Answer::Refused(Refusal::UnknownVerb)),
            Some("version") => Ok(Answer::Refused(Refusal::Version)),
            Some("malformed") => Ok(Answer::Refused(Refusal::Malformed)),
            Some("too_large") => Ok(Answer::Refused(Refusal::TooLarge)),
            Some(_) => Err(ControlError::OtherAnswer),
            None => Err(ControlError::Malformed),
        },
        _ => Err(ControlError::OtherAnswer),
    }
}

fn id(text: Option<String>) -> Result<Uuid, ControlError> {
    text.and_then(|text| Uuid::parse_str(&text).ok())
        .ok_or(ControlError::Malformed)
}

fn decode_health(line: AnswerLine) -> Result<Health, ControlError> {
    let phase = match (line.phase.as_deref(), line.reason) {
        (Some("starting"), _) => MgrPhase::Starting,
        (Some("serving"), _) => MgrPhase::Serving,
        (Some("stopping"), _) => MgrPhase::Stopping,
        (Some("failed"), Some(reason)) if reason.len() <= MAX_REASON_BYTES => {
            MgrPhase::Failed(reason)
        }
        (Some("failed") | None, _) => return Err(ControlError::Malformed),
        (Some(_), _) => return Err(ControlError::OtherAnswer),
    };
    Ok(Health {
        phase,
        device_id: line.device_id.ok_or(ControlError::Malformed)?,
        owner_tag: line.owner_tag.ok_or(ControlError::Malformed)?,
        oldest_request_age_ms: line.oldest_request_age_ms,
        block: line.block,
        mappings: line.mappings,
        chain_layers: line.chain_layers,
        flush_failed: line.flush_failed,
        took_write: line.took_write,
        server_start: line.server_start,
        took_over: line.took_over,
        serve_failed: line.serve_failed,
        refused_for_room: line.refused_for_room,
        at_rest: line.at_rest,
        end_begun: line.end_begun,
        io_errors: line.io_errors,
        lost: line.lost,
        counts: line.counts,
    })
}
