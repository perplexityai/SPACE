//! The error of the file layer.
//!
//! One type for the errors that leave this crate, in the shape of `std::io::Error`: an opaque
//! struct with a small kind, for a caller that must decide by it.

use std::error::Error as StdError;
use std::fmt::Display;

type Cause = Box<dyn StdError + Send + Sync + 'static>;

/// The result of a call of the file layer.
pub type Result<T, E = FileError> = std::result::Result<T, E>;

/// What a [`FileError`] is, for a caller that must turn it into a reply code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileErrorKind {
    /// An OS error number: that of an `io::Error` that carries one, or a `nix` `Errno`.
    Os(i32),
    /// An `io::Error` without an OS error number.
    Io(std::io::ErrorKind),
    /// An error that is neither an `io::Error` nor an `Errno`.
    Other,
}

/// The error of the file layer.
///
/// It prints as the message or the error it holds, with `{}` and with `{:#}`. The causes of
/// that error are not printed; `source()` gives them.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct FileError(Repr);

#[derive(Debug, thiserror::Error)]
enum Repr {
    /// A message without a cause: `bail!`, and `context` on an `Option`.
    #[error("{0}")]
    Message(String),
    /// An error taken over as it is, for example by `?`.
    #[error(transparent)]
    Wrapped(Cause),
}

impl FileError {
    /// An error with a message and no cause.
    pub(crate) fn msg(message: impl Into<String>) -> Self {
        Self(Repr::Message(message.into()))
    }

    /// The kind of the error. Only the error itself is looked at, not its causes.
    ///
    /// A `nix` `Errno` has the kind `Os` with its number, as an `io::Error` with that
    /// number has, so a caller gets the same reply code for both forms of an OS error.
    pub fn kind(&self) -> FileErrorKind {
        let cause = match &self.0 {
            Repr::Message(_) => return FileErrorKind::Other,
            Repr::Wrapped(cause) => cause,
        };
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            return io
                .raw_os_error()
                .map_or(FileErrorKind::Io(io.kind()), FileErrorKind::Os);
        }
        match cause.downcast_ref::<nix::errno::Errno>() {
            Some(errno) => FileErrorKind::Os(*errno as i32),
            None => FileErrorKind::Other,
        }
    }
}

impl From<std::io::Error> for FileError {
    fn from(err: std::io::Error) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<nix::errno::Errno> for FileError {
    fn from(err: nix::errno::Errno) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

/// `.context(..)` on an `Option`, with the call shape of the ported lines.
pub(crate) trait Context<T> {
    /// The value, or an error that holds `context` as its message.
    fn context<C: Display>(self, context: C) -> Result<T>;
}

impl<T> Context<T> for Option<T> {
    fn context<C: Display>(self, context: C) -> Result<T> {
        self.ok_or_else(|| FileError::msg(context.to_string()))
    }
}

/// Returns from the function with an error that holds the formatted message.
macro_rules! bail {
    ($($arg:tt)*) => {
        return Err($crate::lsmt_file::error::FileError::msg(format!($($arg)*)))
    };
}
pub(crate) use bail;

#[cfg(test)]
mod tests;
