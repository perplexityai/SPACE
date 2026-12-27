use std::{io, num::NonZeroU64};

const FORMAT: &str = "ublk-end-1";

/// How a call to [`end_volume_device`](crate::end_volume_device) went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub struct EndAnswer {
    pub outcome: EndOutcome,
    /// What became of the note that a stop was sent.
    pub note: NoteState,
}

/// Only `Gone` means that the device has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndOutcome {
    /// No device has the number. This does not say that the last writes
    /// reached the write file.
    Gone,
    /// No device has the number, and the server lock of the volume could not
    /// be opened. An end only where no server of the volume can add a device.
    GoneUnlocked,
    /// A device with this other tag has the number. It got no stop and no
    /// delete. Either the device to end is gone and its number was used again,
    /// or the caller gave a wrong tag and the device is alive. The README says
    /// when a caller may take it for an end.
    OtherOwner {
        dev_id: u32,
        owner_tag: NonZeroU64,
    },
    /// The device waits for a new server. Only
    /// [`EndHow::GiveUp`](crate::EndHow::GiveUp) ends it.
    WaitsForRecovery,
    /// The device has recovery and reads live with another server than
    /// `server_pid`. A successor may serve it, or that id is old. No stop was
    /// sent, with [`EndHow::GiveUp`](crate::EndHow::GiveUp) neither. Read the
    /// server of the volume again, and call again with it.
    OtherServer,
    /// A stop may still be out, or a note says that one was sent and the device
    /// is not dead. This call cannot end the device, and
    /// [`EndHow::GiveUp`](crate::EndHow::GiveUp) does not change that. With
    /// `kill_server` the death of the server may set the device free.
    Stuck {
        kill_server: bool,
    },
    /// Kill the server once, reap it with a limit, and call again with
    /// `after_kill`.
    KillServer(KillReason),
    /// The delete was accepted, and something still holds the disk open. The
    /// number is not free. Call again.
    StoppedNotFreed,
    /// Another call holds the driver's claim on the volume. This one sent
    /// nothing. Call again.
    Busy,
    /// Another process is ending this device, or the one that this call
    /// started passed the limit and goes on.
    InProgress,
    /// The process that ends the device died or gave no whole answer, or the
    /// driver gave none.
    NotKnown,
    Failed(EndFailure),
}

/// Why the server has to be killed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KillReason {
    /// The server told that a queue failed, so no stop was sent.
    FailureTold,
    /// No stop is out, and the server still lives.
    ServerLives,
}

/// Why nothing was tried, or what broke.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndFailure {
    /// The program could not be started.
    NotStarted(io::ErrorKind),
    /// The device is there and the lock file of its server is not, so nothing
    /// shows whether a server lives. No stop was sent.
    NoServerLock,
    /// The folder of the write file or the server lock in it does not open, as
    /// on a disk that fails or is read-only, and the device is there or was not
    /// read. No stop and no delete was sent.
    ServerLockFile {
        errno: i32,
    },
    /// The folder `claim_dir` is missing, is no folder, or can be written by
    /// another user. Nothing was sent. It stays so until the folder is mended.
    ClaimDir {
        errno: i32,
    },
    /// The server had its claim file in another folder than `claim_dir`, or
    /// for another path of the write file. Nothing was sent. It stays so until
    /// the call names the folder of the server.
    ClaimElsewhere,
    /// The server made its claim file in this boot, and someone removed it.
    /// Nothing was sent. It stays so until the machine has restarted.
    ClaimMissing,
    /// The device is there, and no server of this boot recorded where its claim
    /// file is. No stop was sent. The README says who may go on, and how.
    NoClaimRecord,
    /// The device has no readable tag, so its owner is not known.
    TagUnreadable,
    /// The process that asks also serves the device.
    ServedByCaller,
    Io {
        step: IoStep,
        errno: Option<i32>,
    },
}

/// The step that an I/O error broke.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoStep {
    /// The program could not read its arguments or set itself up.
    Start,
    /// A call to the device failed.
    Device,
    /// The last stop of this call was not sent. An earlier one of it may have
    /// been. If the note kept it back, [`EndAnswer::note`] says why. The device
    /// is still held. Call again.
    Stop,
    /// The driver answered the last stop of this call with an error. No stop
    /// is out, so a later call may send one.
    StopRefused,
}

/// What became of the note that a stop was sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoteState {
    /// The note was on the file system before each stop of this call.
    Written,
    NotWritten(NoteFault),
}

/// Why there is no note of this call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoteFault {
    /// This call sent no stop, so it needed no note.
    NoStopSent,
    /// The note file holds something that is not a whole note. It may be the
    /// rest of one for this device, so this call sent no stop to a device that
    /// is not dead. A person has to look at the file.
    Damaged,
    /// The program gave no whole answer, so a stop and its note are not known.
    NotReported,
    /// The device's `stop-lock` could not be made or taken, and not because
    /// another process has it. No stop was sent, and a note that is there was
    /// left as it is.
    NoLock { errno: Option<i32> },
    /// The id of the running boot could not be read, so no note could be
    /// written and no stop was sent.
    BootNotKnown,
    /// The note could not be read or written, or with no `errno` it was not
    /// written by the limit. The stop that it was for was not sent.
    Io { errno: Option<i32> },
    /// A note of a device that is over, or of a stop that was refused or not
    /// sent, could not be cleared. It keeps the next call for this device
    /// number and tag from sending a stop.
    NotCleared { errno: Option<i32> },
}

impl EndAnswer {
    pub(crate) const fn unreported(outcome: EndOutcome) -> Self {
        Self {
            outcome,
            note: NoteState::NotWritten(NoteFault::NotReported),
        }
    }

    pub(crate) const fn without_stop(outcome: EndOutcome) -> Self {
        Self {
            outcome,
            note: NoteState::NotWritten(NoteFault::NoStopSent),
        }
    }

    /// One line. The last word shows a reader that the line is whole.
    pub(crate) fn to_line(self) -> String {
        format!(
            "{FORMAT} {} {} end\n",
            outcome_word(self.outcome),
            note_word(self.note)
        )
    }

    /// `None` for anything that is not exactly one whole line.
    pub(crate) fn from_line(line: &[u8]) -> Option<Self> {
        let line = std::str::from_utf8(line).ok()?.strip_suffix('\n')?;
        let mut words = line.split(' ');
        let (format, outcome, note, end) =
            (words.next()?, words.next()?, words.next()?, words.next()?);
        if format != FORMAT || end != "end" || words.next().is_some() {
            return None;
        }
        Some(Self {
            outcome: parse_outcome(outcome)?,
            note: parse_note(note)?,
        })
    }
}

fn outcome_word(outcome: EndOutcome) -> String {
    match outcome {
        EndOutcome::Gone => "gone".into(),
        EndOutcome::GoneUnlocked => "gone-unlocked".into(),
        EndOutcome::OtherOwner { dev_id, owner_tag } => format!("other-owner:{dev_id}:{owner_tag}"),
        EndOutcome::WaitsForRecovery => "waits-for-recovery".into(),
        EndOutcome::OtherServer => "other-server".into(),
        EndOutcome::Stuck { kill_server: true } => "stuck:kill".into(),
        EndOutcome::Stuck { kill_server: false } => "stuck".into(),
        EndOutcome::KillServer(KillReason::FailureTold) => "kill:failure-told".into(),
        EndOutcome::KillServer(KillReason::ServerLives) => "kill:server-lives".into(),
        EndOutcome::StoppedNotFreed => "stopped-not-freed".into(),
        EndOutcome::Busy => "busy".into(),
        EndOutcome::InProgress => "in-progress".into(),
        EndOutcome::NotKnown => "not-known".into(),
        EndOutcome::Failed(failure) => match failure {
            // The program cannot say this of itself; only the caller can.
            EndFailure::NotStarted(_) => "not-known".into(),
            EndFailure::NoServerLock => "no-server-lock".into(),
            EndFailure::ServerLockFile { errno } => format!("server-lock-file:{errno}"),
            EndFailure::ClaimDir { errno } => format!("claim-dir:{errno}"),
            EndFailure::ClaimElsewhere => "claim-elsewhere".into(),
            EndFailure::ClaimMissing => "claim-missing".into(),
            EndFailure::NoClaimRecord => "no-claim-record".into(),
            EndFailure::TagUnreadable => "tag-unreadable".into(),
            EndFailure::ServedByCaller => "served-by-caller".into(),
            EndFailure::Io { step, errno } => {
                let step = match step {
                    IoStep::Start => "start",
                    IoStep::Device => "device",
                    IoStep::Stop => "stop",
                    IoStep::StopRefused => "stop-refused",
                };
                format!("{step}-error:{}", errno_word(errno))
            }
        },
    }
}

fn parse_outcome(word: &str) -> Option<EndOutcome> {
    let failed = |failure| Some(EndOutcome::Failed(failure));
    match word {
        "gone" => return Some(EndOutcome::Gone),
        "gone-unlocked" => return Some(EndOutcome::GoneUnlocked),
        "waits-for-recovery" => return Some(EndOutcome::WaitsForRecovery),
        "other-server" => return Some(EndOutcome::OtherServer),
        "stuck:kill" => return Some(EndOutcome::Stuck { kill_server: true }),
        "stuck" => return Some(EndOutcome::Stuck { kill_server: false }),
        "kill:failure-told" => return Some(EndOutcome::KillServer(KillReason::FailureTold)),
        "kill:server-lives" => return Some(EndOutcome::KillServer(KillReason::ServerLives)),
        "stopped-not-freed" => return Some(EndOutcome::StoppedNotFreed),
        "busy" => return Some(EndOutcome::Busy),
        "in-progress" => return Some(EndOutcome::InProgress),
        "not-known" => return Some(EndOutcome::NotKnown),
        "no-server-lock" => return failed(EndFailure::NoServerLock),
        "claim-elsewhere" => return failed(EndFailure::ClaimElsewhere),
        "claim-missing" => return failed(EndFailure::ClaimMissing),
        "no-claim-record" => return failed(EndFailure::NoClaimRecord),
        "tag-unreadable" => return failed(EndFailure::TagUnreadable),
        "served-by-caller" => return failed(EndFailure::ServedByCaller),
        _ => {}
    }
    if let Some(device) = word.strip_prefix("other-owner:") {
        let (dev_id, owner_tag) = device.split_once(':')?;
        return Some(EndOutcome::OtherOwner {
            dev_id: dev_id.parse().ok()?,
            owner_tag: owner_tag.parse().ok()?,
        });
    }
    if let Some(errno) = word.strip_prefix("server-lock-file:") {
        return failed(EndFailure::ServerLockFile {
            errno: errno.parse().ok()?,
        });
    }
    if let Some(errno) = word.strip_prefix("claim-dir:") {
        return failed(EndFailure::ClaimDir {
            errno: errno.parse().ok()?,
        });
    }
    let (step, errno) = word.split_once("-error:")?;
    let step = match step {
        "start" => IoStep::Start,
        "device" => IoStep::Device,
        "stop" => IoStep::Stop,
        "stop-refused" => IoStep::StopRefused,
        _ => return None,
    };
    failed(EndFailure::Io {
        step,
        errno: parse_errno(errno)?,
    })
}

fn note_word(note: NoteState) -> String {
    match note {
        NoteState::Written => "note-written".into(),
        NoteState::NotWritten(NoteFault::NoStopSent) => "no-stop-sent".into(),
        NoteState::NotWritten(NoteFault::Damaged) => "damaged-note".into(),
        NoteState::NotWritten(NoteFault::NotReported) => "note-not-reported".into(),
        NoteState::NotWritten(NoteFault::BootNotKnown) => "boot-not-known".into(),
        NoteState::NotWritten(NoteFault::Io { errno }) => {
            format!("note-error:{}", errno_word(errno))
        }
        NoteState::NotWritten(NoteFault::NoLock { errno }) => {
            format!("no-lock:{}", errno_word(errno))
        }
        NoteState::NotWritten(NoteFault::NotCleared { errno }) => {
            format!("note-not-cleared:{}", errno_word(errno))
        }
    }
}

fn parse_note(word: &str) -> Option<NoteState> {
    Some(NoteState::NotWritten(match word {
        "note-written" => return Some(NoteState::Written),
        "no-stop-sent" => NoteFault::NoStopSent,
        "damaged-note" => NoteFault::Damaged,
        "note-not-reported" => NoteFault::NotReported,
        "boot-not-known" => NoteFault::BootNotKnown,
        _ => {
            let (what, errno) = word.split_once(':')?;
            let errno = parse_errno(errno)?;
            match what {
                "no-lock" => NoteFault::NoLock { errno },
                "note-error" => NoteFault::Io { errno },
                "note-not-cleared" => NoteFault::NotCleared { errno },
                _ => return None,
            }
        }
    }))
}

fn errno_word(errno: Option<i32>) -> String {
    errno.map_or_else(|| "-".into(), |errno| errno.to_string())
}

fn parse_errno(word: &str) -> Option<Option<i32>> {
    match word {
        "-" => Some(None),
        _ => word.parse().ok().map(Some),
    }
}
