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
use pplx_space_disk_record::WriteFile;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod socket;
#[cfg(test)]
mod tests;

pub use socket::{ControlHandler, ServeOptions, SocketControl, bind_control, serve_control};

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
    Rest,
    /// The first request of a seal, see [`SealHold`].
    SealHold(SealHold),
    /// The second request of a seal, see [`SealSwitch`].
    SealSwitch(SealSwitch),
    /// The third request of a seal, see [`SealGoOn`].
    SealGoOn(SealGoOn),
}

/// The first request of a seal, verb `seal_hold`: hold new writes, end
/// those in progress and sync the write file.
///
/// A seal is three requests, so that the caller's record can name the new
/// write file before it takes any write, see
/// [`Supervisor::switch_write_file`](crate::Supervisor::switch_write_file).
/// Each request names its seal by an ID that the caller gives. A held write
/// stays held until the caller says so: the program has no time limit that
/// refuses or releases anything. A repeated [`SealHold`] of the held seal
/// answers the same lengths, and a repeated [`SealSwitch`] of a switched
/// seal answers [`SealSwitched`] again. [`SealGoOn`] closes its seal ID,
/// also one that the program never saw, and a later [`SealHold`] or
/// [`SealSwitch`] with a closed ID is [`SealRefusal::NotHeld`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealHold {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file to seal.
    pub write: Uuid,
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
}

/// The answer to [`SealSwitch`]. It has no digest: the digest of the layer
/// is computed later, while writes run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealSwitched {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the sealed layer.
    pub write: Uuid,
    /// The ID of the write file that comes after it.
    pub coming: Uuid,
    /// The length of the sealed layer's data file in bytes.
    pub length: u64,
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
    /// The ID of the write file that the seal was asked for.
    pub write: Uuid,
}

/// The answer to [`SealGoOn`]. The seal was switched when `current` is the
/// ID of the write file that [`SealSwitch`] named as coming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealGoingOn {
    /// The ID of this seal.
    pub seal: Uuid,
    /// The ID of the write file that the seal was asked for.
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
}

/// What a program answers.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Answer {
    /// The answer to [`Request::Health`].
    Health(Health),
    /// The answer to [`Request::Stop`]: the program ends.
    Stopped,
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
    /// The request was not taken.
    Refused(Refusal),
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
    /// Whether a flush of the volume failed in this program. `Some(false)`
    /// says that none had failed when it answered; `None` says nothing, so
    /// it is not known. A program sets it before it answers the failed
    /// flush to anyone, keeps it until it ends and says it in every phase.
    /// [`pplx_space_disk_record::FLUSH_FAILED_FILE`] is the same word on
    /// disk, for after the program.
    pub flush_failed: Option<bool>,
    /// Whether the write file took a write since it was made. `None` says
    /// nothing, so it is not known. A program that goes on after a recovery
    /// cannot know it and says nothing.
    pub took_write: Option<bool>,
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
    /// The socket could not be reached.
    #[error("the socket could not be reached: {0}")]
    Connect(#[source] io::Error),
    /// The request could not be sent or the answer could not be read.
    #[error("the call broke: {0}")]
    Io(#[source] io::Error),
    /// The call took longer than its limit.
    #[error("no answer within the limit")]
    TimedOut,
    /// The socket was closed before a whole answer came.
    #[error("the socket was closed without an answer")]
    Closed,
    /// The answer is longer than [`MAX_MESSAGE_BYTES`].
    #[error("the answer is longer than {MAX_MESSAGE_BYTES} bytes")]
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
    async fn stop(&self, socket: &Path, limit: Duration) -> Result<(), ControlError>;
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
    index_length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    virtual_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    took_write: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    coming: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current: Option<String>,
}

fn line(message: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    Ok(line)
}

pub(crate) fn encode_request(request: Request) -> io::Result<Vec<u8>> {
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
    };
    line(&SentLine {
        version: PROTOCOL_VERSION.into(),
        verb,
        seal,
        write,
        coming,
    })
}

pub(crate) fn decode_request(line: &[u8]) -> Result<Request, Refusal> {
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
        })),
        "seal_switch" => Ok(Request::SealSwitch(SealSwitch {
            seal: field(seal)?,
            write: field(write)?,
            coming: field(line.coming)?,
        })),
        "seal_go_on" => Ok(Request::SealGoOn(SealGoOn {
            seal: field(seal)?,
            write: field(write)?,
        })),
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
            out.flush_failed = health.flush_failed;
            out.took_write = health.took_write;
        }
        Answer::Stopped => out.answer = "stopped".into(),
        Answer::Resting { write } => {
            out.answer = "resting".into();
            out.write = Some(write.to_string());
        }
        Answer::HoldsWrites => out.answer = "holds_writes".into(),
        Answer::SealHeld(held) => {
            out.answer = "seal_held".into();
            out.seal = Some(held.seal.to_string());
            out.write = Some(held.write.to_string());
            out.length = Some(held.length);
            out.index_length = Some(held.index_length);
            out.virtual_size = Some(held.virtual_size);
            out.took_write = held.took_write;
        }
        Answer::SealSwitched(switched) => {
            out.answer = "seal_switched".into();
            out.seal = Some(switched.seal.to_string());
            out.write = Some(switched.write.to_string());
            out.coming = Some(switched.coming.to_string());
            out.length = Some(switched.length);
        }
        Answer::SealGoingOn(going) => {
            out.answer = "seal_going_on".into();
            out.seal = Some(going.seal.to_string());
            out.write = Some(going.write.to_string());
            out.current = Some(going.current.to_string());
        }
        Answer::SealRefused(refusal) => {
            let name = match refusal {
                SealRefusal::NotHeld => "not_held",
                SealRefusal::OtherFile => "other_file",
                SealRefusal::Undone => "undone",
                SealRefusal::Failed => "failed",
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
        "resting" => line
            .write
            .and_then(|write| Uuid::parse_str(&write).ok())
            .map(|write| Answer::Resting { write })
            .ok_or(ControlError::Malformed),
        "holds_writes" => Ok(Answer::HoldsWrites),
        "seal_held" => Ok(Answer::SealHeld(SealHeld {
            seal: id(line.seal)?,
            write: id(line.write)?,
            length: line.length.ok_or(ControlError::Malformed)?,
            index_length: line.index_length.ok_or(ControlError::Malformed)?,
            virtual_size: line.virtual_size.ok_or(ControlError::Malformed)?,
            took_write: line.took_write,
        })),
        "seal_switched" => Ok(Answer::SealSwitched(SealSwitched {
            seal: id(line.seal)?,
            write: id(line.write)?,
            coming: id(line.coming)?,
            length: line.length.ok_or(ControlError::Malformed)?,
        })),
        "seal_going_on" => Ok(Answer::SealGoingOn(SealGoingOn {
            seal: id(line.seal)?,
            write: id(line.write)?,
            current: id(line.current)?,
        })),
        "seal_refused" => match line.refusal.as_deref() {
            Some("not_held") => Ok(Answer::SealRefused(SealRefusal::NotHeld)),
            Some("other_file") => Ok(Answer::SealRefused(SealRefusal::OtherFile)),
            Some("undone") => Ok(Answer::SealRefused(SealRefusal::Undone)),
            Some("failed") => Ok(Answer::SealRefused(SealRefusal::Failed)),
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
        flush_failed: line.flush_failed,
        took_write: line.took_write,
    })
}
