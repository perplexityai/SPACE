//! Tests of what an undo, a `sync_for_undo`, a seal and a write of one write file do
//! beside each other, and of two refusals around them. They are not in the ported source.

use super::port_readonly::write_layer;
use super::port_readwrite_open::{MIB, Upper, refused};
use super::port_readwrite_write::{LAYOUTS, pattern};
use super::port_undo::Gate;
use super::sealed::layer_of;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::stack::stack_files_from;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, open_file_ro};
use std::sync::Arc;
use uuid::Uuid;

const BLOCK: usize = 4096;

/// A write file with a uuid of its own, with no write yet.
async fn created(layout: RwLayout) -> Upper {
    let upper = Upper::new();
    let mut info = upper.info(layout, MIB);
    info.uuid = Uuid::now_v7();
    create_file_rw(info).await.unwrap();
    upper
}

async fn opened(upper: &Upper, data: &Arc<Gate>) -> LSMTFile {
    LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap()
}

/// `true` would tell the caller that the returned file holds nothing that was written.
#[tokio::test]
async fn the_stacked_file_keeps_that_a_write_was_let_in() {
    for layout in LAYOUTS {
        let upper = created(layout).await;
        let dir = tempfile::tempdir().unwrap();
        let layer = write_layer(&dir, "layer", MIB, &[(8192, 9)], Uuid::from_u128(1), None);
        let lower = open_file_ro(layer_of(layer).await).await.unwrap();
        let data = Gate::new(upper.data.clone());
        let old = opened(&upper, &data).await;
        data.fail_next_call();
        refused(old.write_at(0, &pattern(BLOCK, 5)).await);
        let stacked = stack_files_from(&old, &lower, false).await.unwrap();
        assert!(stacked.took_write(), "{layout:?}");
        assert!(
            !stacked.stop_writes_if_unwritten().await.unwrap(),
            "{layout:?}"
        );
    }
}
