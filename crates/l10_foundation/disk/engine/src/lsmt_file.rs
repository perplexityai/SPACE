//! Parts of the file layer of an LSMT block image; see `README.md`.

pub mod aligned_buffer;
pub mod backend;
pub mod error;
mod helper;
pub mod io;
mod readwrite;
mod stack;
mod sys;
mod types;

pub use helper::{create_mappings_from_sparse, validate_rw_header_pair_paths};
pub use readwrite::{LSMTFile, write_sparse_upper};
pub use stack::{create_file_rw, open_file_rw};
pub use types::{DataStat, LSMTFileType, LayerInfo, MAX_STACK_LAYERS, RwLayout};

#[cfg(test)]
mod tests;
