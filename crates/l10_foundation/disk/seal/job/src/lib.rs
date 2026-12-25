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
//! a crash or an error as well. While the progress file lasts, a repeat never
//! brings back a name that was removed or dropped. It never removes a newer
//! point, given the receiver's rule for removals below, except a name given for
//! a layer after [`list_cut`] took that layer out; the repeat takes it out and
//! reports it. In [`Durability::Durable`] mode, what a call that returns `Ok`
//! took from the file or wrote to it is synced to disk.
//!
//! A name forgotten before it was sent, because its layer went, is kept in the
//! file and named in every [`Report`] until [`acknowledge_dropped`] is told of
//! it.
//!
//! Every point of a volume has a [`PointOrder`], a number the caller raises for
//! each new point. The file keeps the highest one it has taken, and no list of
//! finished points.
//!
//! Repeat a [`note`] whose answer was lost or was [`Error::Io`] until it gets
//! another answer, before a higher order of the same volume is given or
//! removed. Treat an [`InputError`] as final for that order: give the name again
//! only with a new, higher one. After [`Error::Full`] nothing was kept, so a
//! repeat or a new order are both right.
//!
//! [`InputError::PointRemoved`] is the answer for a name whose removal is owed
//! at its order or a higher one, or that was dropped and not yet acknowledged.
//! Neither it nor [`InputError::PointNotKnown`] means that the name was kept,
//! and neither call wrote anything: the caller may repeat it without the name
//! to have its layers taken in.
//!
//! Two limits follow from keeping one number:
//!
//! - A [`drop_points`] repeated after its removal has left the file queues the
//!   removal again. No waiting name of a higher order is touched, but whoever
//!   receives the removal must remove only points whose order is not above the
//!   removal's.
//! - A [`note`] repeated after its point has left the file, sent or removed,
//!   answers [`InputError::PointNotKnown`], also when the first answer was lost.
//!
//! The number is part of the progress file. A file that is lost, unreadable or
//! under a lower bind counter loses it with the rest, owed removals too, and a
//! name given before is then taken as new.

mod calls;
mod file;
mod queue;
mod types;

pub use calls::{acknowledge_dropped, decide, drop_points, left, list_cut, note, unsent};
pub use file::Unreadable;
pub use pplx_space_atomic_file::Durability;
pub use types::{
    Act, Decision, Error, InputError, JobDir, LayerId, Left, LeftLayer, LocalLayer, MAX_FILE_BYTES,
    MAX_FILE_NAME_BYTES, MAX_LAYERS, MAX_NAME_BYTES, MAX_POINT_BYTES, MAX_POINTS, NameError,
    NewPoint, PointName, PointOrder, Report, SandboxId, Step, Unsent, UnsentDrop, UnsentLayer,
    UnsentPoint, VolumeId, VolumeInput,
};

#[cfg(test)]
mod test_support;
