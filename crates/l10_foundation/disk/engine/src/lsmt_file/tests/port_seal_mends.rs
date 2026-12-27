//! Tests of what a seal that was dropped or that failed leaves to a later open, and of
//! the refusals of a seal and of `stack_files`. They are not in the ported source.

use super::port_readonly::write_layer;
use super::port_readwrite_dropped::Held;
use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
use super::port_readwrite_write::LAYOUTS;
use super::sealed::open_file_ro;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, create_file_rw, stack_files_unchecked};
use crate::lsmt_index::format::HeaderTrailer;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;
use uuid::Uuid;
use zerocopy::FromBytes;

#[tokio::test]
async fn an_open_waits_for_a_seal_whose_future_was_dropped() {
    for layout in [RwLayout::LogStructured, RwLayout::HybridLogStructured] {
        let upper = Upper::created(layout, MIB).await;
        let data = Held::new(upper.data.clone());
        let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
            .await
            .unwrap();
        file.write_at(0, &[1; 4096]).await.unwrap();

        // The first write of the seal is held on the pool and its caller goes away.
        data.hold_next_write();
        {
            let mut seal = Box::pin(file.close_seal());
            tokio::select! {
                _ = &mut seal => panic!("the seal did not reach its write"),
                () = data.reached.notified() => {}
            }
        }
        drop(file);

        let mut open = Box::pin(upper.open(vec![]));
        match tokio::time::timeout(Duration::from_millis(500), &mut open).await {
            // An open that does not wait: its write goes where the tail of the seal is
            // still to be written.
            Ok(opened) => {
                let second = opened.unwrap();
                second.write_at(8 * 4096, &[2; 4096]).await.unwrap();
                data.release.notify_one();
                data.landed.notified().await;
                assert!(
                    second.read_at(8 * 4096, 4096).await.unwrap()[..] == [2; 4096],
                    "{layout:?}: the seal was written over an acknowledged write"
                );
                panic!("{layout:?}: the open did not wait for the seal");
            }
            Err(_) => {
                data.release.notify_one();
                assert_message(
                    &refused(open.await),
                    "Cannot open a Sealed LSMT file in RW mode.",
                );
            }
        }
    }
}

/// A write in place takes its range and no lock of the index, so only the wait for every
/// range holds the seal back.
#[tokio::test]
async fn a_seal_waits_for_the_range_of_a_dropped_write_in_place() {
    let upper = Upper::created(RwLayout::HybridLogStructured, MIB).await;
    let data = Held::new(upper.data.clone());
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    file.write_at(0, &[1; 4096]).await.unwrap();

    data.hold_next_write();
    {
        let mut write = Box::pin(file.write_at(0, &[2; 4096]));
        tokio::select! {
            _ = &mut write => panic!("the write did not reach the data file"),
            () = data.reached.notified() => {}
        }
    }

    let mut seal = Box::pin(file.close_seal());
    let poll = seal.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(poll.is_pending());
    assert!(
        file.waits_for_every_range(),
        "the seal does not wait for the range of the write"
    );
    data.release.notify_one();
    assert_eq!(seal.await.unwrap(), None);

    // The block after the header is the one that the two writes wrote.
    let sealed = contents_of_data(&upper).await;
    assert_eq!(
        Sha256::digest(sealed.get(4096..8192).unwrap()),
        Sha256::digest([2; 4096])
    );
}

#[tokio::test]
async fn a_seal_after_a_failed_append_is_refused_and_writes_nothing() {
    for layout in LAYOUTS {
        let upper = Upper::created(layout, MIB).await;
        let index = Held::new(upper.index.clone());
        let file = LSMTFile::open(upper.data.clone(), Some(index.clone()), None, vec![])
            .await
            .unwrap();
        file.write_at(0, &[1; 4096]).await.unwrap();
        index.fail_next_write(0);
        refused(file.write_at(8 * 4096, &[2; 4096]).await);
        let before = contents_of_data(&upper).await;

        assert_message(
            &refused(file.close_seal().await),
            "an earlier append to the index file failed: no write is taken until the file \
             is opened again",
        );
        assert!(contents_of_data(&upper).await == before, "{layout:?}");

        drop(file);
        upper
            .open(vec![])
            .await
            .unwrap()
            .close_seal()
            .await
            .unwrap();
    }
}

/// A write that failed can leave a part of a sector at the end of the data file of a
/// log-structured upper. The records of the seal start on the next sector. From the end of
/// that part to the records the file holds zeros, and the block of the failed write reads
/// as zeros in the layer.
#[tokio::test]
async fn a_log_seal_after_a_failed_write_puts_its_index_on_a_sector() {
    for written in [0, 1, 256, 513, 2048] {
        let upper = Upper::created(RwLayout::LogStructured, MIB).await;
        let data = Held::new(upper.data.clone());
        let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
            .await
            .unwrap();
        file.write_at(0, &[1; 4096]).await.unwrap();
        data.fail_next_write(written);
        refused(file.write_at(8 * 4096, &[2; 4096]).await);

        let digest = file.close_seal().await.unwrap();

        let sealed = contents_of_data(&upper).await;
        let trailer = sealed.get(sealed.len() - 4096..).unwrap();
        let (trailer, _) = HeaderTrailer::read_from_prefix(trailer).unwrap();
        assert_eq!(trailer.index_offset.get() % 512, 0, "{written} bytes");
        // The header block and the first write end at byte 8192, where the failed one starts.
        let records_at = (8192 + written).next_multiple_of(512);
        let index_offset = trailer.index_offset.get();
        assert_eq!(index_offset, records_at as u64, "{written} bytes");
        let part = sealed.get(8192..8192 + written).unwrap();
        assert!(part.iter().all(|&byte| byte == 2), "{written} bytes");
        let pad = sealed.get(8192 + written..records_at).unwrap();
        assert!(pad.iter().all(|&byte| byte == 0), "{written} bytes");
        if let Some(digest) = digest {
            let expected = format!("sha256:{}", hex::encode(Sha256::digest(&sealed)));
            assert_eq!(digest.digest, expected, "{written} bytes");
        }
        let layer = open_file_ro(upper.data.clone()).await.unwrap();
        assert!(layer.read_at(0, 4096).await.unwrap()[..] == [1; 4096]);
        let failed = layer.read_at(8 * 4096, 4096).await.unwrap();
        assert!(failed[..] == [0; 4096], "{written} bytes");
    }
}

/// A guest block that reads as a sealed trailer changes nothing: a sealed upper is
/// refused for writes in each layout, and opens as a layer with that block.
#[tokio::test]
async fn a_sealed_upper_with_a_guest_trailer_is_refused_for_writes_and_opens_as_a_layer() {
    let other = Upper::created(RwLayout::LogStructured, MIB).await;
    other
        .open(vec![])
        .await
        .unwrap()
        .close_seal()
        .await
        .unwrap();
    let other = contents_of_data(&other).await;
    let guest = other.slice(other.len() - 4096..);
    let at = MIB - 4096;

    for (layout, with_index) in [
        (RwLayout::LogStructured, true),
        (RwLayout::HybridLogStructured, true),
        (RwLayout::Sparse, true),
        (RwLayout::Sparse, false),
    ] {
        let upper = Upper::new();
        let mut info = upper.info(layout, MIB);
        if !with_index {
            info.findex = None;
        }
        let file = create_file_rw(info).await.unwrap();
        file.write_at(at, &guest).await.unwrap();
        file.close_seal().await.unwrap();
        drop(file);

        let index = with_index.then(|| upper.index.clone() as Arc<dyn VirtualFile>);
        assert_message(
            &refused(LSMTFile::open(upper.data.clone(), index, None, vec![]).await),
            "Cannot open a Sealed LSMT file in RW mode.",
        );
        let layer = open_file_ro(upper.data.clone()).await.unwrap();
        assert!(
            layer.read_at(at, 4096).await.unwrap() == guest,
            "{layout:?}, index file: {with_index}"
        );
    }
}

async fn contents_of_data(upper: &Upper) -> Bytes {
    let size = upper.data.size().await.unwrap();
    let size = usize::try_from(size).unwrap();
    upper.data.read_at(0, size).await.unwrap()
}

/// A seal that failed leaves no trailer, so an open of the files would take writes.
#[tokio::test]
async fn stack_files_refuses_a_write_file_whose_seal_failed() {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(BLOCK, 1)], Uuid::now_v7(), None);
    let lower = open_file_ro(layer).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let data = Held::new(upper.data.clone());
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    data.fail_next_write(0);
    refused(file.close_seal().await);

    assert_message(
        &refused(stack_files_unchecked(file, &lower).await),
        "stack_files: the write file is sealed",
    );
}

#[tokio::test]
async fn stack_files_refuses_a_write_file_that_was_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(BLOCK, 1)], Uuid::now_v7(), None);
    let lower = open_file_ro(layer).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    assert!(file.stop_writes_if_unwritten().await.unwrap());

    assert_message(
        &refused(stack_files_unchecked(file, &lower).await),
        "stack_files: the write file was stopped while it held nothing",
    );
}

#[tokio::test]
async fn stack_files_refuses_a_write_file_that_failed_a_sync() {
    let dir = tempfile::tempdir().unwrap();
    let layer = write_layer(&dir, "layer", MIB, &[(BLOCK, 1)], Uuid::now_v7(), None);
    let lower = open_file_ro(layer).await.unwrap();
    let upper = Upper::created(RwLayout::LogStructured, MIB).await;
    // `Held` has no sync of its own, which the trait refuses.
    let data = Held::new(upper.data.clone());
    let file = LSMTFile::open(data, Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    refused(file.sync().await);

    assert_message(
        &refused(stack_files_unchecked(file, &lower).await),
        "stack_files: a sync of the write file has failed",
    );
}
