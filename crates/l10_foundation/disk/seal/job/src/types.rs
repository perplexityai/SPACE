use std::collections::HashSet;
use std::fmt;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::file::{FILE_NAME, TEMPORARY_NAME};
use crate::{Durability, Unreadable};

/// The longest checkpoint name, in bytes, not characters.
pub const MAX_NAME_BYTES: usize = 255;
/// The longest file name of a layer, in bytes, not characters.
pub const MAX_FILE_NAME_BYTES: usize = 255;
/// The most layers one call accepts.
pub const MAX_LAYERS: usize = 255;
/// The most checkpoint names and owed removals that can wait to be sent,
/// counted together with the dropped names not yet acknowledged.
pub const MAX_POINTS: usize = 1024;
/// The most bytes those names and removals may take in the progress file. Some
/// characters take six bytes each once written, so a count alone would not keep
/// the file under [`MAX_FILE_BYTES`].
pub const MAX_POINT_BYTES: usize = 512 * 1024;
/// The largest progress file that is read.
///
/// The limit is part of the file's form: to raise it, first ship a reader that
/// takes the larger file.
pub const MAX_FILE_BYTES: usize = 1024 * 1024;

/// Which volume a layer or a progress file belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VolumeId(Uuid);

/// Which sealed layer is meant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LayerId(Uuid);

/// Which sandbox a checkpoint name belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SandboxId(Uuid);

macro_rules! id_methods {
    ($id:ident) => {
        impl $id {
            /// Wraps a UUID that the caller already uses for this thing.
            pub const fn new(id: Uuid) -> Self {
                Self(id)
            }

            /// The UUID this was made from.
            pub const fn as_uuid(self) -> Uuid {
                self.0
            }
        }

        impl fmt::Display for $id {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, formatter)
            }
        }
    };
}
id_methods!(VolumeId);
id_methods!(LayerId);
id_methods!(SandboxId);

/// Why a text cannot be a checkpoint name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NameError {
    /// The name has no characters.
    #[error("the name is empty")]
    Empty,
    /// The name is longer than [`MAX_NAME_BYTES`] bytes.
    #[error("the name is longer than {MAX_NAME_BYTES} bytes")]
    TooLong,
    /// The name holds a NUL byte.
    #[error("the name holds a NUL byte")]
    Nul,
}

/// The name a user gives to a point in a volume's history, so that the point
/// can be found again. It has 1 to [`MAX_NAME_BYTES`] bytes and no NUL.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PointName(String);

impl PointName {
    /// Checks a text and keeps it as a name.
    pub fn new(name: &str) -> Result<Self, NameError> {
        Self::try_from(name.to_owned())
    }

    /// The name as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PointName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl TryFrom<String> for PointName {
    type Error = NameError;

    fn try_from(name: String) -> Result<Self, NameError> {
        if name.is_empty() {
            return Err(NameError::Empty);
        }
        if name.len() > MAX_NAME_BYTES {
            return Err(NameError::TooLong);
        }
        if name.contains('\0') {
            return Err(NameError::Nul);
        }
        Ok(Self(name))
    }
}

impl From<PointName> for String {
    fn from(name: PointName) -> Self {
        name.0
    }
}

/// The order of a checkpoint name's point among the points of one volume.
/// Orders are compared as numbers.
///
/// Every number from 0 to `u64::MAX` is an order.
///
/// The caller keeps the counter and takes a number under the volume's lock, in
/// the same hold as the call that gives it. Within one volume, whatever the
/// sandbox or the name, each new point gets a number higher than every one given
/// before, in the order the calls are made. A repeat of a call gives the number
/// it gave the first time. A name that [`note`](crate::note) refused as changed
/// is given again with a new, higher number, and one refused as not newest with
/// the newest layer and a new, higher number, if it is still wanted. After
/// [`Error::Full`](crate::Error::Full) a repeat or a new number are both right.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PointOrder(u64);

impl PointOrder {
    /// Keeps a number as an order.
    pub const fn new(order: u64) -> Self {
        Self(order)
    }

    /// The order as a number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for PointOrder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, formatter)
    }
}

/// A checkpoint name to be sent, with what goes with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPoint {
    /// The sandbox the name belongs to.
    pub sandbox: SandboxId,
    /// The name.
    pub name: PointName,
    /// The order of this point. See [`PointOrder`].
    pub order: PointOrder,
    /// The layer the name points at, if it points at one.
    pub layer: Option<LayerId>,
}

/// One sealed layer as the caller's own record has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalLayer {
    /// Which layer this is.
    pub id: LayerId,
    /// The volume whose seal made the layer.
    pub home: VolumeId,
    /// The size of the layer in bytes.
    pub size: u64,
    /// The name of the layer's file inside the volume's directory, with no
    /// path in it. It has at most [`MAX_FILE_NAME_BYTES`] bytes.
    pub file_name: String,
}

/// What the caller knows about a volume at the time of a call.
#[derive(Debug, Clone, Copy)]
pub struct VolumeInput<'a> {
    /// The volume.
    pub volume: VolumeId,
    /// Goes up when the volume is bound anew. Progress written under
    /// a lower value is ignored. Under a higher value the call is refused with
    /// [`InputError::NewerBindCounter`] and nothing is written. A holder with a
    /// new value shuts out an older one only once it has written: a call with
    /// nothing to write leaves the file as it was.
    pub bind_counter: u64,
    /// The caller's counter for this machine, passed on with each row.
    pub node_counter: u64,
    /// The version of the volume's layer list, passed on with each row.
    pub list_version: u64,
    /// The layers that this volume's own seals made, oldest first. A layer id
    /// that was taken out of the list never comes back. Listing it again, before
    /// a layer that is still in the file, fails every call with
    /// [`InputError::Order`].
    ///
    /// Read under the same hold of the volume's lock as the call: an older list
    /// undoes a newer one. A call that writes with it takes the layers added
    /// since out of the file, with the names waiting on them, which the report
    /// names, and brings back those cut since. When a brought-back layer stands
    /// in the older list before a layer that is still in the file, the call
    /// fails with [`InputError::Order`] and writes nothing. The names taken out
    /// stay dropped. Until a call with the current list,
    /// [`decide`](crate::decide) may ask for the row of a layer brought back.
    /// [`unsent`](crate::unsent) and [`left`](crate::left) write nothing, but
    /// their report names the same layers and names.
    pub layers: &'a [LocalLayer],
}

impl VolumeInput<'_> {
    pub(crate) fn check(&self) -> Result<(), InputError> {
        if self.layers.len() > MAX_LAYERS {
            return Err(InputError::TooManyLayers {
                count: self.layers.len(),
            });
        }
        let mut seen = HashSet::new();
        for layer in self.layers {
            if !seen.insert(layer.id) {
                return Err(InputError::DuplicateLayer { layer: layer.id });
            }
            if layer.home != self.volume {
                return Err(InputError::OtherHome { layer: layer.id });
            }
            if !is_plain_name(&layer.file_name) {
                return Err(InputError::FileName { layer: layer.id });
            }
        }
        Ok(())
    }
}

fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_FILE_NAME_BYTES
        && name != "."
        // Only ASCII case is folded here.
        && !name.eq_ignore_ascii_case(FILE_NAME)
        && !name.eq_ignore_ascii_case(TEMPORARY_NAME)
        && name != ".."
        && !name.contains(['/', '\0'])
}

/// The directory that holds one volume's layer files and progress file.
#[derive(Debug)]
pub struct JobDir {
    pub(crate) directory: File,
    pub(crate) path: PathBuf,
    pub(crate) durability: Durability,
}

impl JobDir {
    /// Opens the directory. `durability` says whether each write of the
    /// progress file is synced to disk.
    pub fn open(path: impl AsRef<Path>, durability: Durability) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let directory = File::open(&path)?;
        if !directory.metadata()?.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        Ok(Self {
            directory,
            path,
            durability,
        })
    }

    /// Where the file of a layer is.
    pub fn layer_path(&self, layer: &LocalLayer) -> PathBuf {
        self.path.join(&layer.file_name)
    }
}

/// What is wrong with what the caller passed in.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InputError {
    /// The same layer was passed twice.
    #[error("layer {layer} is listed twice")]
    DuplicateLayer {
        /// The repeated layer.
        layer: LayerId,
    },
    /// More than [`MAX_LAYERS`] layers were passed.
    #[error("{count} layers are more than the {MAX_LAYERS} allowed")]
    TooManyLayers {
        /// How many were passed.
        count: usize,
    },
    /// A layer was made by another volume's seal.
    #[error("layer {layer} belongs to another volume")]
    OtherHome {
        /// The layer from elsewhere.
        layer: LayerId,
    },
    /// A layer's file name is not a plain name, is longer than
    /// [`MAX_FILE_NAME_BYTES`] bytes, or is the name of the progress file or
    /// of its temporary in any ASCII case.
    #[error("layer {layer} has a file name that is not a plain name")]
    FileName {
        /// The layer with the bad name.
        layer: LayerId,
    },
    /// The layers are in another order than the progress file has them.
    #[error("the layers are not in the order seen before")]
    Order,
    /// A layer said to be cut from the list is still among the layers passed.
    #[error("layer {layer} is to be removed but is still listed")]
    StillListed {
        /// The layer still there.
        layer: LayerId,
    },
    /// A name is already waiting for the same sandbox and layer with another
    /// order.
    #[error("a waiting name was given again with another order")]
    PointChanged {
        /// The name given again.
        name: PointName,
    },
    /// The point was not added: the removal of its name is owed, at its order
    /// or a higher one, or the point was dropped and is not yet acknowledged.
    /// Nothing of the call was written, its layers neither: the caller may
    /// repeat it without the name.
    #[error("a name was not added: it is removed or dropped")]
    PointRemoved {
        /// The name not added.
        name: PointName,
    },
    /// The point was not added, and the progress file does not know it. Its
    /// order is not above the highest one the file has taken. It may have been
    /// sent, removed, or dropped and acknowledged, or it may never have been
    /// kept, so the caller must not count it as kept.
    #[error("a name was not added and is not known: its order is not above the highest taken")]
    PointNotKnown {
        /// The name not added.
        name: PointName,
    },
    /// The progress file was written under a higher
    /// [`bind_counter`](VolumeInput::bind_counter): the caller's view of the
    /// volume is out of date.
    #[error("the progress file is under bind counter {found}, higher than the caller's")]
    NewerBindCounter {
        /// The bind counter the file names.
        found: u64,
    },
    /// A name points at a listed layer that is not the newest one.
    #[error("a name points at layer {layer}, which is not the newest")]
    PointNotNewest {
        /// The older layer named.
        layer: LayerId,
    },
}

/// Why a call failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The caller's input is wrong; nothing was written.
    #[error("bad input")]
    Input(#[from] InputError),
    /// Reading or writing the progress file failed. The file may already hold
    /// the change.
    #[error("read or write the progress file")]
    Io(#[from] io::Error),
    /// No room for another waiting name or removal; nothing was written.
    /// Dropped names not yet acknowledged take room too.
    #[error("too many names and removals are waiting to be sent")]
    Full,
    /// The path the [`JobDir`] was opened with no longer names that directory;
    /// nothing was read or written. The path is checked once, at the start of
    /// a call: the caller keeps the directory in place during a call, else the
    /// call goes on in the held directory and may answer `Ok`, and
    /// [`Act::Store`] may carry a path that now names another place.
    #[error("the directory's path no longer names the opened directory")]
    Moved,
    /// The progress file is in a newer format than this code writes. Every call,
    /// one that only reads included, is refused, whatever volume or bind counter
    /// the file names, and nothing is written. So the volume gets no seal step
    /// until a newer program or a person comes: a volume bound anew (higher
    /// counter) whose directory still holds a newer build's file gets no
    /// progress on that node until a build that knows the version runs or
    /// something outside takes the file away.
    ///
    /// A file over [`MAX_FILE_BYTES`] is not read as far as its version: it is
    /// reported as [`Unreadable::TooLarge`] and the next write replaces it.
    ///
    /// [`Unreadable::TooLarge`]: crate::Unreadable::TooLarge
    #[error("the progress file is of a newer version ({found}); nothing was written")]
    NewerVersion {
        /// The version the file names.
        found: u64,
    },
}

/// What a call found out that the caller may want to record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Why the progress file could not be used. Progress then starts again
    /// from the input, which only costs calls that are safe to repeat. Waiting
    /// names and owed removals are not in the input, so they are lost.
    pub unreadable: Option<Unreadable>,
    /// Layers that left the input and were forgotten.
    pub dropped_layers: Vec<LayerId>,
    /// Unsent names that were forgotten because their layer left the input or
    /// was given to [`list_cut`](crate::list_cut), and that
    /// [`acknowledge_dropped`](crate::acknowledge_dropped) has not been told
    /// of. Every call that answers names them all again. They are in the order
    /// they were forgotten: those that went in with a layer of the input come
    /// before the others the same call took out, and each group is in the
    /// order it was waiting. They live only in the progress file and are lost
    /// with it, as waiting names are.
    pub dropped_points: Vec<UnsentPoint>,
}

/// The one thing to do next, with all that doing it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Act {
    /// Make the row for a layer in the caller's records.
    Commit {
        /// The volume.
        volume: VolumeId,
        /// The caller's counter for this machine.
        node_counter: u64,
        /// The version of the volume's layer list.
        list_version: u64,
        /// The layer that needs a row.
        layer: LayerId,
        /// The size of the layer in bytes.
        size: u64,
    },
    /// Send a checkpoint name.
    Point {
        /// The volume.
        volume: VolumeId,
        /// The caller's counter for this machine.
        node_counter: u64,
        /// The version of the volume's layer list.
        list_version: u64,
        /// The layer the name points at, if it points at one.
        layer: Option<LayerId>,
        /// The sandbox the name belongs to.
        sandbox: SandboxId,
        /// The name.
        name: PointName,
        /// The order of the name, as the caller gave it.
        order: PointOrder,
    },
    /// Remove a checkpoint name from the caller's records. The name may never
    /// have reached them. Whoever receives this must remove only a point of the
    /// name whose order is not above `order`: a removal can be sent again after
    /// a newer point of the name.
    DropPoint {
        /// The volume.
        volume: VolumeId,
        /// The caller's counter for this machine.
        node_counter: u64,
        /// The version of the volume's layer list.
        list_version: u64,
        /// The sandbox the removal is for.
        sandbox: SandboxId,
        /// The name.
        name: PointName,
        /// The highest order the removal is for.
        order: PointOrder,
    },
    /// Upload a layer and mark it stored.
    Store {
        /// The volume.
        volume: VolumeId,
        /// The layer to upload.
        layer: LayerId,
        /// The layer's file.
        path: PathBuf,
        /// The size of the layer in bytes.
        size: u64,
    },
}

/// Whether there is something to do now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Wait until this time, in milliseconds on the caller's clock.
    NotBefore(u64),
    /// Do this.
    Act(Act),
    /// Everything is sent and stored.
    Nothing,
}

/// The answer of [`decide`](crate::decide).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    /// What to do now.
    pub step: Step,
    /// What was found out on the way.
    pub report: Report,
}

/// A layer whose row is not yet in the caller's records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsentLayer {
    /// Which layer.
    pub id: LayerId,
    /// The size of the layer in bytes.
    pub size: u64,
}

/// A checkpoint name that has not been sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsentPoint {
    /// The sandbox the name belongs to.
    pub sandbox: SandboxId,
    /// The name.
    pub name: PointName,
    /// The order of the name, as the caller gave it.
    pub order: PointOrder,
    /// The layer it points at, if it points at one.
    pub layer: Option<LayerId>,
}

/// The removal of a checkpoint name that is still owed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsentDrop {
    /// The sandbox the removal is for.
    pub sandbox: SandboxId,
    /// The name.
    pub name: PointName,
    /// The highest order the removal is for.
    pub order: PointOrder,
}

/// A layer that still has something owed: a row, or an upload and its mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeftLayer {
    /// Which layer.
    pub id: LayerId,
    /// The layer's row is in the caller's records.
    pub row_in: bool,
    /// When the progress file first saw the layer, on the caller's clock in
    /// milliseconds. It stays while the layer stays listed and the file lasts.
    /// If the file is lost, unreadable or under a lower bind counter, it starts
    /// again at the time of the next call that writes.
    pub since_ms: u64,
}

/// The layers that are not yet stored, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Left {
    /// The layers.
    pub layers: Vec<LeftLayer>,
    /// What was found out on the way.
    pub report: Report,
}

impl Left {
    /// The earliest time among the layers still owed, for an alarm on the age
    /// of the oldest one. See [`LeftLayer::since_ms`] for when it restarts.
    pub fn oldest_since_ms(&self) -> Option<u64> {
        self.layers.iter().map(|layer| layer.since_ms).min()
    }
}

/// Everything that still has to be sent, in the order of sending within each
/// list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsent {
    /// Layers without a row.
    pub layers: Vec<UnsentLayer>,
    /// Names not yet sent.
    pub points: Vec<UnsentPoint>,
    /// Removals not yet sent.
    pub drops: Vec<UnsentDrop>,
    /// What was found out on the way.
    pub report: Report,
}

#[cfg(test)]
mod tests;
