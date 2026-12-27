//! The merge of layers of the sandbox disk; see `README.md`.

mod act;
mod helper;
mod job;
mod merge;
mod pick;
mod ports;

pub use act::{Act, ActKind, ClearCall, Done, HelperGate, RegistryCall};
pub use helper::{
    EXIT_BAD_REQUEST, EXIT_BUILT, EXIT_FAILED, EXIT_LOW_GAIN, EXIT_MISMATCH, HELPER_SUBCOMMAND,
    HelperError, LayerFiles, Opened, build_outcome, read_request, run_helper, write_request,
};
pub use job::{JOB_FILE, Stage, merged_file_name, merged_temporary_name};
pub use merge::{
    Committed, Config, Decision, Discarded, Error, ListLayer, Offer, Status, Step, TakeUp,
    VolumeMerge, discard,
};
pub use pick::{
    Layer, MAX_LAYERS, MappingsStart, PickError, Run, Settings, Start, gains_enough, pick_run,
};
pub use ports::{
    BuildOutcome, BuildRequest, ClearRequest, Helper, LayerIds, LeastGain, RegisterOutcome,
    Registry, RegistryOutcome, RegistryRequest, SourceLayer, UploadOutcome, UploadRequest,
    Uploader,
};
