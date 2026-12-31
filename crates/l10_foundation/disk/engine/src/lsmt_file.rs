//! Parts of the file layer of an LSMT block image; see `README.md`.

pub mod aligned_buffer;
pub mod backend;
pub mod error;
mod helper;
pub mod io;
mod layer_digest;
pub mod merge;
mod read_back;
mod read_plan;
mod readonly;
mod readwrite;
mod stack;
mod stand_ins;
mod sys;
mod types;

pub use error::{StandInError, UnknownVersionError};
pub use helper::{
    create_mappings_from_sparse, read_rw_parent_uuid, read_seal_proof, read_sealed_parent_uuid,
    validate_rw_header_pair_paths,
};
pub use layer_digest::meta_sha256;
pub use readonly::LSMTReadOnlyFile;
pub use readwrite::{
    LSMTFile, NEW_DATA_SIZE, NEW_INDEX_SIZE, SealSyncError, UndoSyncError, read_rw_header,
    undo_unfinished_seal,
};
pub use stack::{
    BoundedOpenError, MappingsRefused, create_file_rw, open_file_rw, open_files_ro_within,
    stack_files_owned, stack_files_owned_unchecked, stack_on_files_ro, stack_on_files_ro_unchecked,
};
pub use stack::{
    is_lsmt, open_file_index, open_file_ro, open_files_ro, open_files_ro_unchecked, stack_files,
    stack_files_from, stack_files_unchecked,
};
pub use stack::{open_file_ro_sealed_now, stack_on_files_ro_sealed_now};
pub use stack::{
    open_files_ro_counted, open_files_ro_within_counted, stack_on_files_ro_sealed_now_counted,
};
pub use stand_ins::{MAX_STAND_INS, StandIns, read_stand_ins, stand_in_tag};
pub use types::{
    DataStat, LSMTFileType, LayerDescriptor, LayerInfo, MAX_STACK_LAYERS, RwLayout, SealProof,
    SealedLayer, SealedNow,
};

#[cfg(test)]
mod tests;
