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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
}

/// The numbers of a block device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockNumber {
    /// The major number.
    pub major: u32,
    /// The minor number.
    pub minor: u32,
}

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
}

/// A request as its line says it.
#[derive(Serialize, Deserialize)]
struct RequestLine {
    version: u64,
    verb: String,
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
    write: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refusal: Option<String>,
}

fn line(message: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    Ok(line)
}

pub(crate) fn encode_request(request: Request) -> io::Result<Vec<u8>> {
    let verb = match request {
        Request::Health => "health",
        Request::Stop => "stop",
        Request::Rest => "rest",
    };
    line(&RequestLine {
        version: PROTOCOL_VERSION.into(),
        verb: verb.into(),
    })
}

pub(crate) fn decode_request(line: &[u8]) -> Result<Request, Refusal> {
    let line: RequestLine = serde_json::from_slice(line).map_err(|_| Refusal::Malformed)?;
    if line.version != u64::from(PROTOCOL_VERSION) {
        return Err(Refusal::Version);
    }
    match line.verb.as_str() {
        "health" => Ok(Request::Health),
        "stop" => Ok(Request::Stop),
        "rest" => Ok(Request::Rest),
        _ => Err(Refusal::UnknownVerb),
    }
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
        }
        Answer::Stopped => out.answer = "stopped".into(),
        Answer::Resting { write } => {
            out.answer = "resting".into();
            out.write = Some(write.to_string());
        }
        Answer::HoldsWrites => out.answer = "holds_writes".into(),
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
    })
}
