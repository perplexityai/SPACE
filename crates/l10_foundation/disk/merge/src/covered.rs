//! Which cut layers a merged layer holds the data of, read from the files.
//!
//! A list that comes from elsewhere does not say what a merged layer took the
//! place of. Its file names the newest layer of its run, and each sealed file
//! names the one under it, so the run is followed down to the merged layer's
//! own parent. A layer that a go-back cut lies on top of a run or beside it,
//! never on that path.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use pplx_space_disk_engine::lsmt_file::io::virtual_file::VirtualFile;
use pplx_space_disk_engine::lsmt_file::{read_seal_proof, read_sealed_parent_uuid, read_stand_ins};
use tokio::runtime::Builder;
use uuid::Uuid;

use crate::engine_files::{NodeFile, open_regular};

/// A layer as the record names it, and its sealed file.
#[derive(Debug, Clone, Copy)]
pub struct LayerFile<'a> {
    pub id: Uuid,
    pub file: &'a Path,
}

/// What a file says of its layer.
struct Said {
    id: Uuid,
    parent: Option<Uuid>,
    stands_for: Vec<Uuid>,
}

impl Said {
    fn answers_to(&self, name: Uuid) -> bool {
        self.id == name || self.stands_for.contains(&name)
    }
}

/// The IDs of the layers of `cuts` whose data `merged` holds. `listed` are the
/// layers of the record's list. Empty unless every file of the path from the
/// top of the run to the parent of `merged` reads and says the ID that the
/// record says: a layer that is not proven to be covered is kept.
///
/// The calls block the thread, and no task of a runtime may make this call.
#[must_use]
pub fn covered_cuts(
    merged: LayerFile<'_>,
    listed: &[LayerFile<'_>],
    cuts: &[LayerFile<'_>],
) -> Vec<Uuid> {
    let Ok(runtime) = Builder::new_current_thread().build() else {
        return Vec::new();
    };
    runtime
        .block_on(follow(merged, listed, cuts))
        .unwrap_or_default()
}

async fn follow(
    merged: LayerFile<'_>,
    listed: &[LayerFile<'_>],
    cuts: &[LayerFile<'_>],
) -> Option<Vec<Uuid>> {
    let merged = said(merged).await?;
    let top = *merged.stands_for.first()?;
    // The oldest layer of the run may name an ID that the layer under the run
    // only answers to.
    let under = match merged.parent {
        Some(parent) => {
            let under = listed.iter().find(|layer| layer.id == parent);
            match under {
                Some(under) => said(*under).await,
                None => None,
            }
        }
        None => None,
    };
    let mut files = Vec::with_capacity(cuts.len());
    for cut in cuts {
        files.extend(said(*cut).await);
    }
    let mut found = Vec::new();
    let mut next = Some(top);
    loop {
        let Some(name) = next else {
            return merged.parent.is_none().then_some(found);
        };
        if merged.parent == Some(name) || under.as_ref().is_some_and(|u| u.answers_to(name)) {
            return Some(found);
        }
        let cut = files
            .iter()
            .find(|cut| cut.id == name)
            .or_else(|| files.iter().find(|cut| cut.answers_to(name)))?;
        if found.contains(&cut.id) {
            return None;
        }
        found.push(cut.id);
        next = cut.parent;
    }
}

async fn said(layer: LayerFile<'_>) -> Option<Said> {
    let file: Arc<dyn VirtualFile> = Arc::new(NodeFile {
        file: open_regular(layer.file).ok()?,
        pacer: None,
        unsynced: AtomicUsize::new(0),
    });
    // What the file says it is, to compare with the record. Nothing is opened
    // with this, and the parent and the other ids come from the file too.
    let id = read_seal_proof(&file).await.ok()?.uuid();
    let parent = read_sealed_parent_uuid(&file).await.ok()?;
    let stands = read_stand_ins(&file).await.ok()?;
    let stands_for = stands.map_or_else(Vec::new, |stands| stands.ids().to_vec());
    (id == layer.id).then_some(Said {
        id,
        parent,
        stands_for,
    })
}
