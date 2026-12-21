//! The error of the file layer.
//!
//! One type for the errors that leave this crate, in the shape of `std::io::Error`: an opaque
//! struct with a small kind, for a caller that must decide by it.

use std::error::Error as StdError;

type Cause = Box<dyn StdError + Send + Sync + 'static>;

/// What a [`FileError`] is, for a caller that must turn it into a reply code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileErrorKind {
    /// An `io::Error` that carries an OS error number.
    Os(i32),
    /// An `io::Error` without an OS error number.
    Io(std::io::ErrorKind),
    /// An error that is not an `io::Error`.
    Other,
}

/// The error of the file layer.
///
/// It prints as the error it holds, with `{}` and with `{:#}`. The causes of that error are
/// not printed; `source()` gives them.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct FileError(Repr);

#[derive(Debug, thiserror::Error)]
enum Repr {
    /// An error taken over as it is, for example by `?`.
    #[error(transparent)]
    Wrapped(Cause),
}

impl FileError {
    /// The kind of the error. Only the error itself is looked at, not its causes.
    pub fn kind(&self) -> FileErrorKind {
        let Repr::Wrapped(cause) = &self.0;
        match cause.downcast_ref::<std::io::Error>() {
            Some(io) => io
                .raw_os_error()
                .map_or(FileErrorKind::Io(io.kind()), FileErrorKind::Os),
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

#[cfg(test)]
mod tests;
