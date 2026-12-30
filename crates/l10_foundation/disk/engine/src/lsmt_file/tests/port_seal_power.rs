//! Power cuts and failed calls in a seal, on the model of `port_undo_power.rs`.

use super::port_readwrite_open::refused;
use super::port_undo_power::{
    EXACT_TAIL, Keep, LONG_TAIL, NEW, OLD, SHAPES, Shape, check_power_cuts, check_state,
    opens_sealed_over, parent_of, seal_onto, torn_headers, undo, written,
};
use crate::lsmt_file::SealSyncError;
use crate::lsmt_file::error::FileError;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use std::error::Error;
use std::fs;

fn seal_sync_error(error: &FileError) -> Option<&SealSyncError> {
    let mut cause: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(error) = cause {
        if let Some(found) = error.downcast_ref::<SealSyncError>() {
            return Some(found);
        }
        cause = error.source();
    }
    None
}

/// The calls of a seal of `shape` that change the data file or sync it.
async fn calls_of_a_seal(shape: Shape) -> usize {
    let w = written(shape).await;
    w.data.dies_at(usize::MAX);
    seal_onto(&w, NEW).await.unwrap();
    w.data.calls()
}

/// Cuts 1 to 6: at every call of a seal that changes the parent.
#[tokio::test]
async fn a_power_cut_at_any_call_of_a_seal_leaves_the_old_parent_or_a_refusal() {
    for shape in SHAPES {
        for call in 0..calls_of_a_seal(shape).await {
            let about = format!("{shape:?}, stopped at call {call}");
            let w = written(shape).await;
            w.data.dies_at(call);
            refused(seal_onto(&w, NEW).await);
            check_power_cuts(&w, NEW, &about).await;
            // The process ends and the cache stays.
            let cache = fs::read(w.upper.data_path()).unwrap();
            check_state(&w, &cache, NEW, &format!("{about}, cache")).await;
        }
    }
}

/// Cut 6, with the header torn inside its sector.
#[tokio::test]
async fn a_header_that_a_seal_tore_is_mended_by_the_undo() {
    for shape in SHAPES {
        // The last call of a seal is the sync of the header.
        let last = calls_of_a_seal(shape).await - 1;
        let w = written(shape).await;
        w.data.dies_at(last);
        refused(seal_onto(&w, NEW).await);
        for (name, state) in torn_headers(&w.data.power_cut(Keep::Nothing)) {
            check_state(&w, &state, NEW, &format!("{shape:?} {name}")).await;
        }
    }
}

/// Cuts 7 and 8: after `Ok` the layer and its new parent are on the disk.
#[tokio::test]
async fn after_a_seal_a_power_cut_leaves_the_whole_layer_on_the_new_parent() {
    for shape in SHAPES {
        let w = written(shape).await;
        seal_onto(&w, NEW).await.unwrap();
        let state = w.data.power_cut(Keep::Nothing);
        if shape == EXACT_TAIL {
            assert_eq!(state.len() as u64, w.data_len, "{shape:?}");
        }
        if shape == LONG_TAIL {
            assert!((state.len() as u64) < w.data_len, "{shape:?}");
        }
        fs::write(w.upper.data_path(), &state).unwrap();
        assert_eq!(parent_of(&w.upper).await, Some(NEW), "{shape:?}");
        assert!(
            opens_sealed_over(&w.upper, NEW, &w.image).await,
            "{shape:?}"
        );
        refused(w.upper.open(vec![]).await);
    }
}

/// A seal that keeps the parent writes no header, and is on the disk all the same.
#[tokio::test]
async fn after_a_seal_with_the_same_parent_a_power_cut_leaves_the_whole_layer() {
    for shape in SHAPES {
        let w = written(shape).await;
        w.file.close_seal().await.unwrap();
        fs::write(w.upper.data_path(), w.data.power_cut(Keep::Nothing)).unwrap();
        assert!(
            opens_sealed_over(&w.upper, OLD, &w.image).await,
            "{shape:?}"
        );
    }
}

#[tokio::test]
async fn a_failed_sync_of_a_seal_has_the_seal_sync_error_and_nothing_follows_it() {
    const TRAILER: &str =
        "the sync of the trailer in the seal failed: the seal may not be on the disk";
    const CUT: &str = "the sync of the cut in the seal failed: the seal may not be on the disk";
    const HEADER: &str =
        "the sync of the header in the seal failed: the seal may not be on the disk";
    for shape in SHAPES {
        let syncs: &[&str] = if shape == LONG_TAIL {
            &[TRAILER, CUT, HEADER]
        } else {
            &[TRAILER, HEADER]
        };
        for (number, what) in syncs.iter().enumerate() {
            let about = format!("{shape:?}, sync {number}");
            let w = written(shape).await;
            w.data.fail_sync(number, Keep::Nothing);
            let error = refused(seal_onto(&w, NEW).await);
            let found = seal_sync_error(&error).unwrap_or_else(|| panic!("{about}: {error:#}"));
            assert_eq!(found.to_string(), *what, "{about}");
            assert_eq!(
                found.source().unwrap().to_string(),
                "the sync failed",
                "{about}"
            );
            refused(w.file.sync().await);
            // The header is written only after the syncs before it.
            let parent = if *what == HEADER { NEW } else { OLD };
            assert_eq!(parent_of(&w.upper).await, Some(parent), "{about}");
        }
    }
}

#[tokio::test]
async fn a_failed_write_or_cut_in_a_seal_is_no_sync_error_and_is_undone() {
    let log = SHAPES[0];
    let calls = calls_of_a_seal(log).await;
    // The first write of the trailer, and the write of the header.
    let mut cases = vec![(log, 0), (log, calls - 2)];
    // The cut of the tail: before its sync, the header write and the last sync.
    cases.push((LONG_TAIL, calls_of_a_seal(LONG_TAIL).await - 4));
    for (shape, call) in cases {
        let about = format!("{shape:?}, call {call}");
        let w = written(shape).await;
        w.data.dies_at(call);
        let error = refused(seal_onto(&w, NEW).await);
        assert!(seal_sync_error(&error).is_none(), "{about}: {error:#}");
        assert_eq!(parent_of(&w.upper).await, Some(OLD), "{about}");
        undo(&w, w.upper.data.clone()).await.unwrap();
        assert_eq!(parent_of(&w.upper).await, Some(OLD), "{about}");
        w.upper.open(vec![]).await.unwrap();
    }
}
