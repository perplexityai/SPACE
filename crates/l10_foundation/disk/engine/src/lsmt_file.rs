//! Parts of the file layer of an LSMT block image; see `README.md`.

pub mod aligned_buffer;
pub mod backend;
pub mod error;
mod helper;
pub mod io;
mod layer_digest;
mod read_back;
mod read_plan;
mod readonly;
mod readwrite;
mod stack;
mod sys;
mod types;

pub use error::UnknownVersionError;
pub use helper::{
    create_mappings_from_sparse, read_rw_parent_uuid, read_sealed_parent_uuid,
    validate_rw_header_pair_paths,
};
pub use layer_digest::meta_sha256;
pub use readonly::LSMTReadOnlyFile;
pub use readwrite::{LSMTFile, SealSyncError, UndoSyncError, undo_unfinished_seal};
pub use stack::{
    BoundedOpenError, MappingsRefused, create_file_rw, open_file_rw, open_files_ro_within,
    stack_files_owned, stack_files_owned_unchecked, stack_on_files_ro,
};
pub use stack::{
    is_lsmt, open_file_index, open_file_ro, open_files_ro, open_files_ro_unchecked, stack_files,
    stack_files_unchecked,
};
pub use types::{
    DataStat, LSMTFileType, LayerDescriptor, LayerInfo, MAX_STACK_LAYERS, RwLayout, SealProof,
    SealedLayer,
};

#[cfg(test)]
mod tests;
