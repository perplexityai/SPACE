//! The run of a merge of layers, taken from its sealed layers.
//!
//! `merge_run_data` goes from the layers of a run to the data of the new layer: it checks and
//! loads each layer, plans the merge with [`plan_merge`] and copies the data with
//! [`copy_pieces_in_flight`]. It writes the data only. The writer of the merged layer,
//! [`write_merged_layer`](super::write::write_merged_layer), is its caller and adds the rest.
//!
//! This file is new code and not a port. Each layer is a [`SealedLayer`] and is checked as a
//! read-only open checks it (`helper.rs`: `read_sealed_metadata`): the bytes of a file are
//! no proof of its seal.

#[cfg(test)]
use std::num::NonZeroUsize;

use crate::lsmt_file::error::{Context, Result};
use crate::lsmt_file::helper::{load_sealed_layer_index, read_sealed_metadata};
use crate::lsmt_file::io::virtual_file::VirtualFile;
#[cfg(test)]
use crate::lsmt_file::merge::copy::WillRead;
use crate::lsmt_file::merge::copy::{CopyError, CopyReads, CopySource, copy_pieces_in_flight};
use crate::lsmt_file::merge::plan_merge;
use crate::lsmt_file::types::{ALIGNMENT, MAX_STACK_LAYERS, SealedLayer};
use crate::lsmt_index::index::{ReadOnlyIndex, SegmentMapping};

/// The most layers of a run: one less than the most layers of a stack.
pub const MAX_RUN_LAYERS: usize = MAX_STACK_LAYERS - 1;

/// Why the layers of a run are refused as a whole. It is the source of the error that the load
/// of a run gives.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum RunError {
    /// A merge takes the place of two or more layers.
    #[error("a run of {count} layers, and a run has at least 2")]
    TooFewLayers { count: usize },
    /// The run has more than [`MAX_RUN_LAYERS`] layers.
    #[error("a run of {count} layers, and a run has at most {MAX_RUN_LAYERS}")]
    TooManyLayers { count: usize },
    /// A layer has another virtual size than the oldest layer. `layer` is its place in the
    /// run, where 0 is the oldest, and the sizes are in bytes.
    #[error("layer {layer} of the run has a virtual size of {size} bytes, and layer 0 has {first}")]
    VirtualSizeMismatch { layer: usize, size: u64, first: u64 },
    /// The layers have a virtual size of 0, which says that they have none. The records are
    /// cut at the virtual size, so nothing of them would be left and no compare would see it.
    #[error("the layers of the run have no virtual size")]
    NoVirtualSize,
}

/// One sealed layer of a run, loaded.
pub(super) struct RunLayer {
    /// The records of the layer, each with tag 0.
    pub(super) index: ReadOnlyIndex,
    /// The size of the file in bytes.
    pub(super) file_size: u64,
}

/// The layers of a run, the oldest first, all of one virtual size.
pub(super) struct Run {
    pub(super) layers: Vec<RunLayer>,
    /// In bytes.
    pub(super) virtual_size: u64,
}

/// What [`merge_run_data`] gives: what the caller needs for the header block and the tail of
/// the new file.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) struct MergedRun {
    /// The index of the new layer, as [`MergePlan::mappings`](super::MergePlan::mappings).
    pub mappings: Vec<SegmentMapping>,
    /// The sector after the last sector of data in the new file.
    pub data_end: u64,
    /// The virtual size of each layer of the run, and so of the new layer, in bytes.
    pub virtual_size: u64,
}

/// Writes the data of the layer that takes the place of a run of sealed layers.
///
/// `layers_oldest_first` holds each layer of the run with the proof of its seal: the oldest
/// layer first and the newest last. `target` is the file of the new layer. `data_start` is
/// the sector of `target` at which the data starts; a file with a header block of 4096 bytes gives 8.
/// `buffer_bytes`, `ahead_bytes`, `will_read` and `sink` are those of [`copy_pieces_ahead`](super::copy::copy_pieces_ahead).
///
/// Every layer is checked and loaded before the first write. The function refuses, with a
/// [`RunError`] as the source of its error, fewer than 2 layers, more than [`MAX_RUN_LAYERS`]
/// layers (in both cases without a read) and layers whose virtual sizes are not all equal. A
/// layer that a read-only open would refuse for its proof gives the error of that check,
/// with the place of the layer in front. An error of a read or of a write keeps the kind of
/// the error of the file.
///
/// The function writes the data and nothing else: the header block and the tail of the new
/// file are written by the caller of this step.
#[cfg(test)]
pub(super) async fn merge_run_data<S>(
    layers_oldest_first: &[SealedLayer],
    target: &dyn VirtualFile,
    data_start: u64,
    buffer_bytes: usize,
    ahead_bytes: u64,
    will_read: &WillRead<'_>,
    sink: S,
) -> Result<MergedRun>
where
    S: FnMut(&[u8]) + Send,
{
    let reads = CopyReads {
        in_flight: NonZeroUsize::MIN,
        ahead_bytes,
        will_read,
    };
    merge_run_data_in_flight(
        layers_oldest_first,
        target,
        data_start,
        buffer_bytes,
        &reads,
        sink,
    )
    .await
}

/// [`merge_run_data`], whose copy reads as `reads` says.
pub(super) async fn merge_run_data_in_flight<S>(
    layers_oldest_first: &[SealedLayer],
    target: &dyn VirtualFile,
    data_start: u64,
    buffer_bytes: usize,
    reads: &CopyReads<'_>,
    sink: S,
) -> Result<MergedRun>
where
    S: FnMut(&[u8]) + Send,
{
    let run = load_run(layers_oldest_first).await?;
    let indexes: Vec<&ReadOnlyIndex> = run.layers.iter().map(|layer| &layer.index).collect();
    let plan = explain(plan_merge(&indexes, data_start), "plan of the merge")?;
    let sources: Vec<CopySource<'_>> = layers_oldest_first
        .iter()
        .zip(&run.layers)
        .map(|(sealed, layer)| CopySource {
            file: sealed.file.as_ref(),
            size: layer.file_size,
        })
        .collect();
    let copy = copy_pieces_in_flight(&sources, target, &plan, buffer_bytes, reads, sink);
    match copy.await {
        Ok(_) => {}
        Err(err) => {
            let message = format!("copy of the merge: {err}");
            return match err {
                // The error of the file stays under the message, so that its kind stays.
                CopyError::Read { source, .. } | CopyError::Write { source, .. } => {
                    Err(source).context(message)
                }
                other => Err(other).context(message),
            };
        }
    }
    Ok(MergedRun {
        mappings: plan.mappings,
        data_end: plan.data_end,
        virtual_size: run.virtual_size,
    })
}

/// Checks and loads the layers of a run, the oldest first. It writes nothing.
pub(super) async fn load_run(layers_oldest_first: &[SealedLayer]) -> Result<Run> {
    let count = layers_oldest_first.len();
    if count < 2 {
        return refuse(RunError::TooFewLayers { count });
    }
    if count > MAX_RUN_LAYERS {
        return refuse(RunError::TooManyLayers { count });
    }
    let mut layers = Vec::with_capacity(count);
    let mut first = None;
    for (place, sealed) in layers_oldest_first.iter().enumerate() {
        let (layer, size) = match load_layer(sealed).await {
            Ok(loaded) => loaded,
            Err(err) => {
                let message = format!("layer {place} of the run: {err}");
                return Err(err).context(message);
            }
        };
        let first = *first.get_or_insert(size);
        if size != first {
            return refuse(RunError::VirtualSizeMismatch {
                layer: place,
                size,
                first,
            });
        }
        layers.push(layer);
    }
    if first == Some(0) {
        return refuse(RunError::NoVirtualSize);
    }
    Ok(Run {
        layers,
        virtual_size: first.unwrap_or_default(),
    })
}

/// Loads one sealed layer and gives it with its virtual size in bytes.
async fn load_layer(sealed: &SealedLayer) -> Result<(RunLayer, u64)> {
    let metadata = read_sealed_metadata(sealed).await?;
    let mut mappings =
        load_sealed_layer_index(&sealed.file, metadata.index_offset, metadata.index_size).await?;
    // The seal of this crate writes no record past the virtual size, but the load takes a
    // file that holds some. They are no part of the disk, so they are not merged.
    let end = metadata.virtual_size / ALIGNMENT;
    mappings.retain_mut(|mapping| {
        if mapping.end() > end {
            mapping.backward_end_to(end);
        }
        mapping.length() > 0
    });
    let layer = RunLayer {
        index: ReadOnlyIndex::new(mappings)?,
        // The check of the proof compared this with the size of the file.
        file_size: sealed.proof.file_size(),
    };
    Ok((layer, metadata.virtual_size))
}

fn refuse<T>(error: RunError) -> Result<T> {
    explain(Err(error), "merge refused")
}

/// The error of the file layer for `error`: the message is `what` and the message of `error`,
/// and `error` is the source.
fn explain<T, E>(result: std::result::Result<T, E>, what: &str) -> Result<T>
where
    E: std::error::Error + Send + Sync + 'static,
{
    match result {
        Ok(value) => Ok(value),
        Err(error) => {
            let message = format!("{what}: {error}");
            Err(error).context(message)
        }
    }
}
