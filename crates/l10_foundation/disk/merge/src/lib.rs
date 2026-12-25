//! The merge of layers of the sandbox disk; see `README.md`.

mod pick;

pub use pick::{Layer, MAX_LAYERS, PickError, Run, Settings, pick_run};
