//! The argument line of a control process and the one line it answers with.

use std::ffi::{OsStr, OsString};
use std::num::{NonZeroI32, NonZeroU64};
use std::str::FromStr;

use crate::DeviceShape;

/// One control command. `device` and `owner` name the device in each. A
/// command that makes, starts or recovers a device also names its shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    /// `ADD_DEV` and `SET_PARAMS` for a disk of `size_bytes`.
    Add {
        device: u32,
        owner: NonZeroU64,
        size_bytes: u64,
        shape: DeviceShape,
    },
    /// `START_DEV` for the server `pid`, once it fetches.
    Start {
        device: u32,
        owner: NonZeroU64,
        pid: NonZeroI32,
        shape: DeviceShape,
    },
    /// `START_USER_RECOVERY`, before the next server opens the device.
    BeginRecovery {
        device: u32,
        owner: NonZeroU64,
        size_bytes: u64,
        shape: DeviceShape,
    },
    /// `END_USER_RECOVERY` for the server `pid`, once it fetches.
    EndRecovery {
        device: u32,
        owner: NonZeroU64,
        pid: NonZeroI32,
        shape: DeviceShape,
    },
    /// Open the drive's block node, sync it and close it.
    Sync {
        device: u32,
        owner: NonZeroU64,
        major: u32,
        minor: u32,
    },
}

const ADD: &str = "add";
const START: &str = "start";
const BEGIN_RECOVERY: &str = "begin-recovery";
const END_RECOVERY: &str = "end-recovery";
const SYNC: &str = "sync";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RequestError {
    /// Not a command and the number of arguments that it takes.
    #[error("expected a command and its arguments")]
    Shape,
    #[error("unknown command")]
    UnknownCommand,
    /// The argument at this place, from 1, is no number of its kind.
    #[error("argument {0} is not valid")]
    Argument(u8),
}

fn number<T: FromStr>(word: &OsStr, place: u8) -> Result<T, RequestError> {
    let parsed = word.to_str().and_then(|word| word.parse().ok());
    parsed.ok_or(RequestError::Argument(place))
}

impl Request {
    pub fn to_args(self) -> Vec<OsString> {
        let mut named = None;
        let (command, device, owner, last) = match self {
            Self::Add {
                device,
                owner,
                size_bytes,
                shape,
            } => {
                named = Some(shape);
                (ADD, device, owner, size_bytes.to_string())
            }
            Self::Start {
                device,
                owner,
                pid,
                shape,
            } => {
                named = Some(shape);
                (START, device, owner, pid.to_string())
            }
            Self::BeginRecovery {
                device,
                owner,
                size_bytes,
                shape,
            } => {
                named = Some(shape);
                (BEGIN_RECOVERY, device, owner, size_bytes.to_string())
            }
            Self::EndRecovery {
                device,
                owner,
                pid,
                shape,
            } => {
                named = Some(shape);
                (END_RECOVERY, device, owner, pid.to_string())
            }
            Self::Sync {
                device,
                owner,
                major,
                minor,
            } => (SYNC, device, owner, format!("{major}:{minor}")),
        };
        let words = [command.to_owned(), device.to_string(), owner.to_string()];
        let shape = named.map(|shape| shape.word().to_owned());
        let words = words.into_iter().chain([last]).chain(shape);
        words.map(Into::into).collect()
    }

    pub fn from_args(args: &[OsString]) -> Result<Self, RequestError> {
        let [command, device, owner, last, rest @ ..] = args else {
            return Err(RequestError::Shape);
        };
        let takes_shape = matches!(
            command.to_str(),
            Some(ADD | START | BEGIN_RECOVERY | END_RECOVERY)
        );
        if rest.len() != usize::from(takes_shape) {
            return Err(RequestError::Shape);
        }
        let device = number(device, 1)?;
        let owner = number(owner, 2)?;
        let size = || match number(last, 3)? {
            size if size > 0 && u64::is_multiple_of(size, 4096) => Ok(size),
            _ => Err(RequestError::Argument(3)),
        };
        let pid = || match number::<NonZeroI32>(last, 3)? {
            pid if pid.get() > 1 => Ok(pid),
            _ => Err(RequestError::Argument(3)),
        };
        let shape = || {
            let word = rest.first().and_then(|word| word.to_str());
            let shape = word.and_then(DeviceShape::from_word);
            shape.ok_or(RequestError::Argument(4))
        };
        Ok(match command.to_str() {
            Some(ADD) => Self::Add {
                device,
                owner,
                size_bytes: size()?,
                shape: shape()?,
            },
            Some(START) => Self::Start {
                device,
                owner,
                pid: pid()?,
                shape: shape()?,
            },
            Some(BEGIN_RECOVERY) => Self::BeginRecovery {
                device,
                owner,
                size_bytes: size()?,
                shape: shape()?,
            },
            Some(END_RECOVERY) => Self::EndRecovery {
                device,
                owner,
                pid: pid()?,
                shape: shape()?,
            },
            Some(SYNC) => {
                let numbers = last.to_str().and_then(|last| last.split_once(':'));
                let (major, minor) = numbers.ok_or(RequestError::Argument(3))?;
                Self::Sync {
                    device,
                    owner,
                    major: number(major.as_ref(), 3)?,
                    minor: number(minor.as_ref(), 3)?,
                }
            }
            _ => return Err(RequestError::UnknownCommand),
        })
    }
}

/// What a control process says on stdout. No answer at all means that the end
/// of the command is not known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// The device stands; these go to its server.
    Added {
        max_io_buf_bytes: u32,
        flags: u64,
    },
    /// The device is live at this block number.
    Started {
        major: u32,
        minor: u32,
    },
    /// The sync of the drive ended well. Any other end, and no answer, mean
    /// that it is not known to be synced.
    Synced {
        major: u32,
        minor: u32,
    },
    Failed(String),
}

impl Answer {
    pub fn to_line(&self) -> String {
        match self {
            Self::Added {
                max_io_buf_bytes,
                flags,
            } => format!("added {max_io_buf_bytes} {flags}\n"),
            Self::Started { major, minor } => format!("started {major} {minor}\n"),
            Self::Synced { major, minor } => format!("synced {major} {minor}\n"),
            Self::Failed(why) => format!("failed {}\n", why.replace('\n', " ")),
        }
    }

    /// Only a whole line counts.
    pub fn parse(text: &str) -> Option<Self> {
        let line = text
            .strip_suffix('\n')
            .filter(|line| !line.contains('\n'))?;
        let (word, rest) = line.split_once(' ')?;
        if word == "failed" {
            return Some(Self::Failed(rest.to_owned()));
        }
        match (word, rest.split(' ').collect::<Vec<_>>().as_slice()) {
            ("added", [bytes, flags]) => Some(Self::Added {
                max_io_buf_bytes: bytes.parse().ok()?,
                flags: flags.parse().ok()?,
            }),
            ("started", [major, minor]) => Some(Self::Started {
                major: major.parse().ok()?,
                minor: minor.parse().ok()?,
            }),
            ("synced", [major, minor]) => Some(Self::Synced {
                major: major.parse().ok()?,
                minor: minor.parse().ok()?,
            }),
            _ => None,
        }
    }
}
