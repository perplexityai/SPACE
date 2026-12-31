//! The merge of layers of the sandbox disk; see `README.md`.

mod act;
mod covered;
mod engine_files;
mod helper;
mod job;
mod merge;
mod pace;
mod pick;
mod ports;
mod sweep;

pub use act::{Act, ActKind, ClearCall, Done, HelperGate, RegistryCall};
pub use covered::{LayerFile, covered_cuts};
pub use engine_files::{EngineFiles, layer_list_sha256, layer_meta_sha256, layer_virtual_size};
pub use helper::{
    EXIT_BAD_REQUEST, EXIT_BUILT, EXIT_FAILED, EXIT_LOW_GAIN, EXIT_MISMATCH, EXIT_NO_ROOM,
    EXIT_UNMERGEABLE, HELPER_SUBCOMMAND, HeldBuild, HelperError, LayerFiles, MergedIds,
    build_outcome, output_bound, read_request, run_helper, write_request,
};
pub use job::{JOB_FILE, Stage, merged_file_name, merged_temporary_name};
pub use merge::{
    Committed, Config, Decision, Discarded, Error, ListLayer, Offer, Status, Step, TakeUp,
    VolumeMerge, discard,
};
pub use pace::{MIB_PER_SECOND_VAR, MOST_READS_IN_FLIGHT, Pace, PaceError, READS_IN_FLIGHT_VAR};
pub use pick::{
    Layer, MAX_LAYERS, MappingsStart, PickError, Run, Settings, Start, gains_enough, pick_run,
};
pub use ports::{
    BuildOutcome, BuildRequest, ClearRequest, Helper, LayerIds, LeastGain, RegisterOutcome,
    Registry, RegistryOutcome, RegistryRequest, SourceLayer, UploadOutcome, UploadRequest,
    Uploader,
};
pub use sweep::{Named, Swept, sweep_merged_files, sweep_temporary_files};
