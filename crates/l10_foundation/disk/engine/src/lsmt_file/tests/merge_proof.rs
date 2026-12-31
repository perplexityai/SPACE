//! A merge takes a layer only with the proof of its seal, as a read-only open does.

use super::port_readonly::{sealed_bytes, write_layer};
use super::port_readwrite_open::MIB;
use super::port_readwrite_write::LAYOUTS;
use super::port_seal_proof::forged_upper;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::{FileError, SealError};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::merge::write::write_merged_layer;
use crate::lsmt_file::{SealProof, SealedLayer};
use std::error::Error as _;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;

const BLOCK: u64 = 4096;

#[tokio::test]
async fn a_write_file_that_has_the_shape_of_a_layer_is_not_merged() {
    for layout in LAYOUTS {
        // Whether the forged trailer copies the header of the upper.
        for copy in [true, false] {
            let (upper, uuid) = forged_upper(layout, copy).await;
            let found = upper.data.size().await.unwrap();
            // A trailer that copies the header passes for a layer by its bytes, so only the
            // record of the owner tells: here it has the size of an earlier, other file.
            let (size, want) = if copy {
                let sealed = 3 * BLOCK;
                (sealed, SealError::FileSize { sealed, found })
            } else {
                (found, SealError::BlocksDiffer { field: "uuid" })
            };
            let forged = SealedLayer {
                file: upper.data.clone(),
                proof: SealProof::new(uuid, size).unwrap(),
            };

            let dir = TempDir::new().unwrap();
            let base_uuid = Uuid::now_v7();
            let base_size = sealed_bytes(MIB, &[], &[], base_uuid, None).len();
            let base = SealedLayer {
                file: write_layer(&dir, "base", MIB, &[], base_uuid, None),
                proof: SealProof::new(base_uuid, u64::try_from(base_size).unwrap()).unwrap(),
            };

            let path = dir.path().join("merged");
            std::fs::write(&path, b"").unwrap();
            let target: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_rw(&path, true).unwrap());
            let error = write_merged_layer(&[base, forged], &target, Uuid::now_v7(), None, None)
                .await
                .unwrap_err();

            // The place of the layer stands in front, and `source()` leads to the refusal.
            let cause = error.source().unwrap().downcast_ref::<FileError>().unwrap();
            assert_eq!(cause.downcast_ref(), Some(&want), "{layout:?}: {error}");
            assert_eq!(target.size().await.unwrap(), 0, "{layout:?}");
        }
    }
}
