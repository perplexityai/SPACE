//! The merge of layers of the sandbox disk; see `README.md`.

mod act;
mod job;
mod merge;
mod pick;
mod ports;

pub use act::{Act, ActKind, ClearCall, Done, HelperGate, RegistryCall};
pub use job::{JOB_FILE, Stage, merged_file_name};
pub use merge::{
    Committed, Config, Decision, Discarded, Error, ListLayer, Offer, Status, Step, TakeUp,
    VolumeMerge, discard,
};
pub use pick::{Layer, MAX_LAYERS, PickError, Run, Settings, pick_run};
pub use ports::{
    BuildOutcome, BuildRequest, ClearRequest, Helper, LayerIds, Registry, RegistryOutcome,
    RegistryRequest, SourceLayer, UploadOutcome, UploadRequest, Uploader,
};
