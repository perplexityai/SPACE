//! The error of the file layer.
//!
//! One type for the errors that leave this crate, in the shape of `std::io::Error`: an opaque
//! struct with a small kind, for a caller that must decide by it.

use crate::lsmt_file::sys::SysError;
use crate::lsmt_file::types::LayerDescriptor;
use crate::lsmt_index::index::IndexError;
use std::error::Error as StdError;
use std::fmt::Display;
use uuid::Uuid;

type Cause = Box<dyn StdError + Send + Sync + 'static>;

/// The result of a call of the file layer.
pub type Result<T, E = FileError> = std::result::Result<T, E>;

/// Not in the ported source: the header or the trailer of a layer file names a layer format
/// version that this code does not know. Such a file is not read: a later format read as
/// this one can give wrong data and no error.
///
/// It is the cause of the [`FileError`] of the refused call, whose kind is
/// [`FileErrorKind::UnknownVersion`], so a caller finds it through `source()`.
#[derive(Debug, thiserror::Error)]
#[error(
    "the {block} of the layer file has format version {version}.{sub_version}, and only 1.1 is \
     read"
)]
pub struct UnknownVersionError {
    /// `"header"` or `"trailer"`.
    pub block: &'static str,
    pub version: u8,
    pub sub_version: u8,
}

/// Why `read_at` of an LSMT file gives no bytes: there is no memory for a buffer of the
/// length of the read. [`FileError::downcast_ref`] gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("read_at cannot allocate a buffer of {len} bytes")]
pub struct ReadBufferError {
    pub len: usize,
}

/// What a [`FileError`] is, for a caller that must turn it into a reply code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileErrorKind {
    /// An OS error number: that of an `io::Error` that carries one, of a `nix` `Errno`, or of
    /// a `SysError::Errno`.
    Os(i32),
    /// An `io::Error` without an OS error number.
    Io(std::io::ErrorKind),
    /// A layer file of a format version that this code does not know: see
    /// [`UnknownVersionError`]. It is no failure of the disk.
    UnknownVersion,
    /// An error that carries no OS error number and is not an `io::Error`.
    Other,
    /// The seal of `close_seal_and_reopen` or `close_seal_onto_lowers` ended well, so the
    /// data file is a whole layer, and what came after it failed. The error has
    /// [`SealedNotReopenedError`] in its cause chain. The write file takes no write and no
    /// second seal: open the sealed data file instead.
    SealedNotReopened,
}

/// The cause of a refused read of a write file that `stack_files` has replaced.
#[derive(Debug, thiserror::Error)]
#[error("the file was stacked: the object that stack_files returned has its files")]
pub(crate) struct MovedError;

/// The cause of an error of the kind [`FileErrorKind::SealedNotReopened`]. `source()`
/// gives the error of what failed after the seal.
#[derive(Debug, thiserror::Error)]
#[error("the seal ended well and the sealed file was not reopened")]
pub struct SealedNotReopenedError {
    /// What the seal answered, as [`close_seal`] gives it: no later call gives it.
    ///
    /// [`close_seal`]: crate::lsmt_file::LSMTFile::close_seal
    pub descriptor: Option<LayerDescriptor>,
    #[source]
    cause: Cause,
}

/// Why [`stack_files`](crate::lsmt_file::stack_files) does not take the write file for the
/// child of the newest lower layer, or why [`open_files_ro`](crate::lsmt_file::open_files_ro)
/// does not take a layer of its list for the child of the one under it. A `layer` is the
/// position in that list, where the oldest is 0. An open or a path check of a write file
/// gives [`DataIndexMismatch`](Self::DataIndexMismatch). [`FileError::downcast_ref`] gives it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParentError {
    /// The parent field of the write file is empty, no uuid or the nil uuid.
    #[error("the write file names no parent")]
    UpperNamesNoParent,
    /// The write file was made over another layer.
    #[error(
        "parent uuid mismatch at the write file: it names {declared}, the newest lower layer is {newest}"
    )]
    Mismatch { declared: Uuid, newest: Uuid },
    /// The parent field of a layer over another is empty, no uuid or the nil uuid.
    #[error("layer {layer} of the list names no parent, and a layer lies under it")]
    LayerNamesNoParent { layer: usize },
    /// A layer was made over another layer than the one under it in the list.
    #[error(
        "parent uuid mismatch at layer {layer} of the list: it names {declared}, the layer under it is {below}"
    )]
    LayerMismatch {
        layer: usize,
        declared: Uuid,
        below: Uuid,
    },
    /// The oldest layer names a parent: the layers under it are not in the list.
    #[error("the oldest layer names the parent {declared}: the layers under it are missing")]
    BaseNamesParent { declared: Uuid },
    /// The parent field of the oldest layer holds bytes that are neither empty nor a uuid.
    #[error("the parent field of the oldest layer is malformed: it is neither empty nor a uuid")]
    BaseParentMalformed,
    /// The headers of the data file and of the index file of a write file name different
    /// parents.
    #[error("RW data/index parent UUID mismatch")]
    DataIndexMismatch,
}

/// Why ids are no [`StandIns`](crate::lsmt_file::StandIns), why a tag cannot be read, or
/// why a read-only open does not take the stand-ins of a proof. `layer` is the merged
/// layer, `None` where the call does not know it. [`FileError::downcast_ref`] gives it for
/// the open of one layer, as [`SealError`].
#[derive(Debug, thiserror::Error)]
pub enum StandInError {
    /// A set of no ids, or a tag that counts 0.
    #[error("the stand-ins of layer {layer:?} name no id")]
    Empty { layer: Option<Uuid> },
    /// More ids than [`MAX_STAND_INS`](crate::lsmt_file::MAX_STAND_INS).
    #[error("layer {layer:?} would stand in for {count} ids, over the limit")]
    TooMany { layer: Option<Uuid>, count: usize },
    /// The nil uuid as a stand-in, or as the layer that stands in.
    #[error("the stand-ins of layer {layer:?} have a nil uuid")]
    NilId { layer: Option<Uuid> },
    /// An id twice, or the id of the layer itself.
    #[error("the stand-ins of layer {layer:?} name {id} twice or are of {id} itself")]
    Repeated { layer: Option<Uuid>, id: Uuid },
    /// The user tag is not all zero and is no tag of this version.
    #[error("the user tag of layer {layer} is not a stand-in tag")]
    Malformed { layer: Uuid },
    /// The proof and the trailer do not name the same ids in the same order.
    #[error("layer {layer} is listed to stand in for {listed:?}, and its file says {in_file:?}")]
    Differs {
        layer: Uuid,
        listed: Vec<Uuid>,
        in_file: Vec<Uuid>,
    },
    /// The trailer of the file cannot be read.
    #[error("the stand-ins of layer {layer:?} cannot be read")]
    Read {
        layer: Option<Uuid>,
        #[source]
        source: FileError,
    },
}

/// Why the open of a sparse upper refuses a record of its index file that has a place in
/// the data file. A sparse write goes to the place of its sector, whatever the index says,
/// so a record of another place reads what a write of another sector put there. All the
/// numbers are sectors. [`FileError::downcast_ref`] gives it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SparseMappingError {
    /// The place in the data file is not that of the sector of the disk.
    #[error(
        "the index file maps sector {logical} of a sparse upper to sector {physical} of the data file, not to sector {expected}"
    )]
    Displaced {
        logical: u64,
        physical: u64,
        expected: u64,
    },
    /// The mapping does not end inside the image.
    #[error(
        "the index file has a mapping past the image of a sparse upper: {sectors} sectors at sector {logical} of an image of {image} sectors"
    )]
    PastImage {
        logical: u64,
        sectors: u32,
        image: u64,
    },
}

/// Why a read-only open does not take a file for the sealed layer of its
/// [`SealProof`](crate::lsmt_file::SealProof). [`FileError::downcast_ref`] gives it for
/// the open of one layer; the open of several puts the number of the layer in front, and
/// `source()` leads to it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SealError {
    /// A proof cannot name the nil uuid: it names no layer.
    #[error("the proof of a sealed layer cannot name the nil uuid")]
    NilUuid,
    /// A proof cannot name a file of 0 bytes: a sealed layer has a header and a trailer.
    #[error("the proof of a sealed layer cannot name a file of 0 bytes")]
    ZeroSize,
    /// The digest given to a proof is not 64 lowercase hex characters.
    #[error("the meta_sha256 of a sealed layer is 64 lowercase hex characters")]
    BadMetaSha256,
    /// The record has no digest for a sealed layer that has a file, so it is not opened.
    #[error("it has no meta_sha256")]
    NoMetaSha256,
    /// The header or the index of the file is not the one that was sealed.
    #[error("the file does not have the meta_sha256 of the sealed layer {sealed}")]
    MetaSha256Differs { sealed: Uuid },
    /// The file is longer or shorter than the layer was when it was sealed.
    #[error("the sealed layer had {sealed} bytes at its seal, the file has {found}")]
    FileSize { sealed: u64, found: u64 },
    /// The first block of the file and the last are not of one layer.
    #[error("the header and the trailer of the layer differ in the {field}")]
    BlocksDiffer { field: &'static str },
    /// The two blocks agree on a layer that is not the one of the proof.
    #[error("the file does not have the uuid of the sealed layer {sealed}")]
    OtherLayer { sealed: Uuid },
}

/// The error of the file layer.
///
/// It prints as the message or the error it holds, with `{}` and with `{:#}`. The causes of
/// that error are not printed; `source()` gives them. An error with a message in front of it
/// (`context` on a `Result`) prints as the message, and `source()` gives the error.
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
    /// An error with a message in front of it: `context` on a `Result`.
    #[error("{message}")]
    Context { message: String, source: Cause },
}

impl FileError {
    /// An error with a message and no cause.
    pub(crate) fn msg(message: impl Into<String>) -> Self {
        Self(Repr::Message(message.into()))
    }

    /// The error of a read of a replaced write file.
    pub(crate) fn moved() -> Self {
        Self(Repr::Context {
            message: "moved: use the returned object".into(),
            source: Box::new(MovedError),
        })
    }

    /// Whether the error is the refusal of a read of a write file that `stack_files`
    /// has replaced, also where a message stands in front of it. The read is to be made
    /// again on the object that `stack_files` returned.
    pub fn is_moved(&self) -> bool {
        let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(self);
        while let Some(error) = cause {
            if error.is::<MovedError>() {
                return true;
            }
            cause = error.source();
        }
        false
    }

    /// The error of a call that sealed a write file and then failed with `cause`.
    pub(crate) fn sealed_not_reopened(descriptor: Option<LayerDescriptor>, cause: Self) -> Self {
        Self(Repr::Context {
            message: "sealed, not reopened".into(),
            source: Box::new(SealedNotReopenedError {
                descriptor,
                cause: Box::new(cause),
            }),
        })
    }

    /// The error that this one holds, without a message in front of it; an error that is
    /// only a message is held as it is.
    pub(crate) fn into_cause(self) -> Cause {
        match self.0 {
            Repr::Wrapped(cause) | Repr::Context { source: cause, .. } => cause,
            message @ Repr::Message(_) => Box::new(Self(message)),
        }
    }

    /// The error under this one, or under its message, where it is an `E`.
    pub fn downcast_ref<E: StdError + 'static>(&self) -> Option<&E> {
        match &self.0 {
            Repr::Message(_) => None,
            Repr::Wrapped(cause) | Repr::Context { source: cause, .. } => cause.downcast_ref(),
        }
    }

    /// The kind of the error. Only the error itself is looked at, not its causes. A message
    /// in front of an error (`context` on a `Result`) does not change the kind: it is the
    /// kind of the error under the message.
    ///
    /// A `nix` `Errno` and a `SysError::Errno` have the kind `Os` with their number, as an
    /// `io::Error` with that number has, so a caller gets the same reply code for each form
    /// of an OS error.
    pub fn kind(&self) -> FileErrorKind {
        let cause = match &self.0 {
            Repr::Message(_) => return FileErrorKind::Other,
            Repr::Wrapped(cause) | Repr::Context { source: cause, .. } => cause,
        };
        if cause.is::<SealedNotReopenedError>() {
            return FileErrorKind::SealedNotReopened;
        }
        if cause.is::<UnknownVersionError>() {
            return FileErrorKind::UnknownVersion;
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            return io
                .raw_os_error()
                .map_or(FileErrorKind::Io(io.kind()), FileErrorKind::Os);
        }
        if let Some(errno) = cause.downcast_ref::<nix::errno::Errno>() {
            return FileErrorKind::Os(*errno as i32);
        }
        if let Some(SysError::Errno(errno)) = cause.downcast_ref::<SysError>() {
            return FileErrorKind::Os(*errno as i32);
        }
        cause
            .downcast_ref::<Self>()
            .map_or(FileErrorKind::Other, Self::kind)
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

impl From<SysError> for FileError {
    fn from(err: SysError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<ParentError> for FileError {
    fn from(err: ParentError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<ReadBufferError> for FileError {
    fn from(err: ReadBufferError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<StandInError> for FileError {
    fn from(err: StandInError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<SealError> for FileError {
    fn from(err: SealError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<SparseMappingError> for FileError {
    fn from(err: SparseMappingError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

impl From<IndexError> for FileError {
    fn from(err: IndexError) -> Self {
        Self(Repr::Wrapped(Box::new(err)))
    }
}

/// `.context(..)` and `.with_context(..)` on an `Option` and on a `Result`, with the call
/// shape of the ported lines.
pub(crate) trait Context<T> {
    /// The value, or an error that holds `context` as its message. The error of a `Result`
    /// is kept under the message: `source()` gives it, and the kind is its kind.
    fn context<C: Display>(self, context: C) -> Result<T>;

    /// As [`Context::context`]; the message is made only for an error.
    fn with_context<C: Display, F: FnOnce() -> C>(self, context: F) -> Result<T>;
}

impl<T> Context<T> for Option<T> {
    fn context<C: Display>(self, context: C) -> Result<T> {
        self.ok_or_else(|| FileError::msg(context.to_string()))
    }

    fn with_context<C: Display, F: FnOnce() -> C>(self, context: F) -> Result<T> {
        self.ok_or_else(|| FileError::msg(context().to_string()))
    }
}

impl<T, E: StdError + Send + Sync + 'static> Context<T> for Result<T, E> {
    fn context<C: Display>(self, context: C) -> Result<T> {
        self.with_context(|| context)
    }

    fn with_context<C: Display, F: FnOnce() -> C>(self, context: F) -> Result<T> {
        self.map_err(|source| {
            FileError(Repr::Context {
                message: context().to_string(),
                source: Box::new(source),
            })
        })
    }
}

/// Returns from the function with an error that holds the formatted message.
macro_rules! bail {
    ($($arg:tt)*) => {
        return Err($crate::lsmt_file::error::FileError::msg(format!($($arg)*)))
    };
}
pub(crate) use bail;

/// Returns from the function with an error that holds the formatted message, unless the
/// condition holds.
macro_rules! ensure {
    ($cond:expr, $($arg:tt)*) => {
        if !$cond {
            $crate::lsmt_file::error::bail!($($arg)*);
        }
    };
}
pub(crate) use ensure;

#[cfg(test)]
mod tests;
