//! What the merge needs from its caller. Every call here may be made again
//! after a stop of the process, so each must be safe to repeat.

use std::future::Future;
use std::path::PathBuf;

use uuid::Uuid;

/// A layer of the run, as the helper needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceLayer {
    pub id: Uuid,
    /// Bytes of the layer's file.
    pub size: u64,
    /// Mappings in the layer's index, as the caller read them, if known.
    pub mappings: Option<u64>,
    /// SHA-256 of the whole layer file as the store's row has it, 64
    /// lower-case hex characters, if the row has one: of the whole file, or of
    /// its piece list.
    pub digest: Option<String>,
    /// Plain name of the file in the volume's directory, if there is one.
    pub file: Option<String>,
    /// Key of the layer in the store, if there is one.
    pub key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildRequest {
    pub directory: PathBuf,
    /// The run, oldest first.
    pub run: Vec<SourceLayer>,
    pub merged: Uuid,
    /// Plain name that the merged file must have in `directory`.
    pub file: String,
    /// The layer just under the run, if there is one.
    pub under: Option<Uuid>,
    /// The ids that the layer under the run answers to besides its own.
    pub under_stands_for: Vec<Uuid>,
    /// The ids that the merged layer answers to: the newest layer of the run,
    /// then those that one answered to.
    pub stands_for: Vec<Uuid>,
    /// Set when the run is merged for its mappings. The helper then writes no
    /// file unless [`crate::gains_enough`] says so of the plan.
    pub least_gain: Option<LeastGain>,
    /// Name the merged layer by the SHA-256 of its piece list instead of that
    /// of the whole file.
    pub name_by_piece_list: bool,
}

/// What a merged layer must gain to be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeastGain {
    /// Sum of the mappings of the run.
    pub run_mappings: u64,
    /// How many per cent fewer the merged layer must have.
    pub per_cent: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildOutcome {
    /// The run can never be merged: a layer has a virtual size of 0, or the
    /// sizes differ. The job counts it as a failed try.
    Unmergeable { reason: String },
    /// The disk could not hold space for the merged file, so nothing was
    /// written. The try failed, as with [`Self::Failed`].
    NoRoom { reason: String },
    /// The helper ran out of the memory that it may take. The try failed, as
    /// with [`Self::Failed`].
    OutOfMemory { reason: String },
    /// The file is in place under its name and equals the run.
    Built {
        size: u64,
        /// The SHA-256 that names the merged layer, as
        /// [`BuildRequest::name_by_piece_list`] asked, as 64 lower-case hex
        /// characters. Another form counts as a failed try. This
        /// crate does not check the value.
        digest: String,
    },
    /// The built file differs from the run. The job is dropped for good.
    Mismatch,
    /// The plan of the merged layer has this many mappings, which gains less
    /// than was asked. No file was written.
    LowGain { mappings: u64 },
    /// Any other failure. The step is tried again.
    Failed { reason: String },
}

pub trait Helper: Send + Sync {
    /// Builds the merged file from the run, compares it and renames it into
    /// place. A file that an earlier try left under the name is replaced.
    ///
    /// The work must end when the future is dropped. A build that goes on
    /// after its act is gone could remove or rewrite a merged file that was
    /// offered meanwhile.
    fn build(&self, request: &BuildRequest) -> impl Future<Output = BuildOutcome> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistryRequest<'a> {
    pub volume: Uuid,
    /// The caller's fence number, passed through unchanged.
    pub fence: u64,
    pub run: &'a [Uuid],
    pub merged: Uuid,
    /// Bytes of the merged file.
    pub size: u64,
}

/// What names the prepared row of a dropped job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClearRequest<'a> {
    pub volume: Uuid,
    /// The caller's fence number, passed through unchanged.
    pub fence: u64,
    pub run: &'a [Uuid],
    pub merged: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryOutcome {
    Done,
    Refused { reason: String },
    Unreachable { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegisterOutcome {
    Done {
        /// The new version of the volume's list of layers, as the control
        /// plane's answer carries it. `None` if the answer carries none: never
        /// fill one in. Without it the call counts as a failed try.
        list_version: Option<u64>,
    },
    Refused {
        reason: String,
    },
    Unreachable {
        reason: String,
    },
}

pub trait Registry: Send + Sync {
    /// Makes the row of the merged layer, as prepared. Done if the row is
    /// there already, with the same list version as the first time. Refused
    /// means that there is no row.
    fn register(
        &self,
        request: RegistryRequest<'_>,
    ) -> impl Future<Output = RegisterOutcome> + Send;

    /// Removes the prepared row. Done if there is none.
    fn clear(&self, request: ClearRequest<'_>) -> impl Future<Output = RegistryOutcome> + Send;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadRequest {
    pub volume: Uuid,
    pub merged: Uuid,
    /// The merged file.
    pub path: PathBuf,
    /// Bytes of the merged file.
    pub size: u64,
    /// SHA-256 of the whole merged file as 64 lower-case hex characters, as
    /// the helper gave it. This crate checks its form, not its value.
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadOutcome {
    Stored {
        key: String,
    },
    /// The file differs from its size or digest. The job is dropped for good.
    Differs {
        reason: String,
    },
    /// The store will not take the file, and asking again gives the same. The
    /// job is held: its file and its row stay, no step runs and nothing is
    /// offered, until the job is dropped.
    Refused {
        reason: String,
    },
    /// The store could not be reached. The step is tried again.
    Unreachable {
        reason: String,
    },
}

pub trait Uploader: Send + Sync {
    /// Stores the merged file under the volume and answers its key.
    fn upload(&self, request: &UploadRequest) -> impl Future<Output = UploadOutcome> + Send;
}

/// Where the ids of new layers come from. An id must never be given twice: a
/// merged file is named by it, and a kept one could be overwritten.
pub trait LayerIds: Send + Sync {
    fn new_layer_id(&self) -> Uuid;
}
