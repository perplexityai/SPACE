//! Parts of the file layer of an LSMT block image; see `README.md`.

pub mod aligned_buffer;
pub mod backend;
pub mod error;
mod helper;
pub mod io;
mod read_plan;
mod readonly;
mod readwrite;
mod stack;
mod sys;
mod types;

pub use helper::{create_mappings_from_sparse, validate_rw_header_pair_paths};
pub use readonly::LSMTReadOnlyFile;
pub use readwrite::LSMTFile;
pub use stack::{create_file_rw, open_file_rw};
pub use stack::{
    is_lsmt, open_file_index, open_file_ro, open_files_ro, open_files_ro_unchecked, stack_files,
    stack_files_unchecked,
};
pub use types::{
    DataStat, LSMTFileType, LayerInfo, MAX_STACK_LAYERS, RwLayout, SealProof, SealedLayer,
};

#[cfg(test)]
mod tests;
