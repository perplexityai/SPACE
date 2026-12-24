//! Parts of the file layer of an LSMT block image; see `README.md`.

pub mod aligned_buffer;
pub mod backend;
pub mod error;
mod helper;
pub mod io;
pub mod sys;
mod types;

pub use helper::{
    checkpoint_sparse_index, create_mappings_from_sparse, validate_rw_header_pair_paths,
};
pub use types::{DataStat, LSMTFileType, LayerInfo, MAX_STACK_LAYERS, RwLayout};

#[cfg(test)]
mod tests;
