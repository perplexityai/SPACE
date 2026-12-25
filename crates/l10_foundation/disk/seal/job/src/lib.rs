//! Keeps track of what still has to happen after layers of a volume are
//! sealed: each sealed layer gets a row in the caller's records, each
//! checkpoint name is sent or, when asked, removed, and each layer is uploaded
//! and marked stored.
//!
//! A sealed layer is a finished, read-only file of disk data in the volume's
//! directory. The caller's own record is the proof that a layer exists, and
//! the caller passes the layers in at every call. This crate keeps only the
//! progress, in one file in the same directory.
//!
//! The caller must hold the volume's lock around every call here. The crate
//! starts no thread and no timer and keeps no global state.
//!
//! Every call here is safe to repeat with the layers the caller has now, after
//! a crash or an error as well. In [`Durability::Durable`] mode, what a call
//! that returns `Ok` took from the file or wrote to it is synced to disk.
//!
//! A name forgotten before it was sent, because its layer went, is kept in the
//! file and named in every [`Report`] until [`acknowledge_dropped`] is told of
//! it.

mod calls;
mod file;
mod queue;
mod types;

pub use calls::{acknowledge_dropped, decide, drop_points, left, list_cut, note, unsent};
pub use file::Unreadable;
pub use pplx_space_atomic_file::Durability;
pub use types::{
    Act, Decision, Error, InputError, JobDir, LayerId, Left, LeftLayer, LocalLayer, MAX_FILE_BYTES,
    MAX_FILE_NAME_BYTES, MAX_LAYERS, MAX_NAME_BYTES, MAX_ORDER_BYTES, MAX_POINT_BYTES, MAX_POINTS,
    NameError, NewPoint, OrderError, PointName, PointOrder, Report, SandboxId, Step, Unsent,
    UnsentDrop, UnsentLayer, UnsentPoint, VolumeId, VolumeInput,
};

#[cfg(test)]
mod test_support;
