//! Tests of calls that meet: a read that waits for a write gives the bytes of that write,
//! and hybrid writes of other blocks at the same time are all taken. The order of the first
//! is fixed. A fault that the second is for shows only when two threads meet in the plan.

use super::port_readwrite_dropped::Held;
use super::port_readwrite_open::{MIB, Upper};
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, LayerInfo, RwLayout, create_file_rw};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::{Arc, Barrier, Mutex};
use std::task::{Context, Waker};

/// Block `old` is mapped, and a write of blocks 0 and 1 is held at the data file. A read
/// of both blocks starts and waits. It must give the bytes of that write.
async fn read_that_waits(layout: RwLayout, old: u64) {
    let upper = Upper::created(layout, MIB).await;
    let data = Held::new(upper.data.clone());
    let index = upper.index.clone();
    let file = LSMTFile::open(data.clone(), Some(index), None, vec![])
        .await
        .unwrap();
    let file = Arc::new(file);
    file.write_at(old * 4096, &[1; 4096]).await.unwrap();

    let mut new = vec![2_u8; 4096];
    new.resize(8192, 3);
    data.hold_next_write();
    let (writer, bytes) = (file.clone(), new.clone());
    let write = tokio::spawn(async move { writer.write_at(0, &bytes).await });
    data.reached.notified().await;

    let mut read = Box::pin(file.read_at(0, 8192));
    let poll = read.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(poll.is_pending(), "the read did not wait");
    data.release.notify_one();
    assert_eq!(write.await.unwrap().unwrap(), 8192);

    let read = read.await.unwrap();
    let got = (read[0], read[4096]);
    assert!(
        read == new,
        "WAITING READ {layout:?}: want (2, 3), got {got:?}"
    );
}

#[tokio::test]
async fn a_sparse_read_that_waits_gives_each_block_its_own_bytes() {
    read_that_waits(RwLayout::Sparse, 0).await;
}

#[tokio::test]
async fn a_hybrid_read_that_waits_gives_the_whole_write() {
    read_that_waits(RwLayout::HybridLogStructured, 1).await;
}

#[derive(Default)]
struct Memory(Mutex<Vec<u8>>);

#[async_trait]
impl VirtualFile for Memory {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let bytes = self.0.lock().unwrap();
        let start = (offset as usize).min(bytes.len());
        let end = (start + len).min(bytes.len());
        Ok(Bytes::copy_from_slice(&bytes[start..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let mut bytes = self.0.lock().unwrap();
        let (start, end) = (offset as usize, offset as usize + data.len());
        if bytes.len() < end {
            bytes.resize(end, 0);
        }
        bytes[start..end].copy_from_slice(data);
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.0.lock().unwrap().len() as u64)
    }
}

const WRITERS: usize = 4;
const ROUNDS: usize = 24;
/// The sectors of one write. Every second one is mapped before, so a write takes a place
/// at the end of the data file 512 times.
const SECTORS: usize = 1024;

/// Runs `work` on a runtime of this thread.
fn block_on<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(work)
}

/// Each writer has blocks of its own, so no write may be refused.
#[test]
fn writes_of_other_blocks_at_the_same_time_are_all_taken() {
    let span = SECTORS * 512;
    let size = (WRITERS * ROUNDS * span) as u64;
    let file = block_on(async {
        let (data, index) = (Memory::default(), Memory::default());
        let mut info = LayerInfo::new(Arc::new(data), Some(Arc::new(index)), size);
        info.rw_layout = RwLayout::HybridLogStructured;
        let made = create_file_rw(info).await.unwrap();
        for sector in (0..WRITERS * ROUNDS * SECTORS).step_by(2) {
            let at = (sector * 512) as u64;
            made.write_at(at, &[0xEE; 512]).await.unwrap();
        }
        made
    });

    let barrier = Barrier::new(WRITERS);
    let refused = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (file, barrier, refused) = (&file, &barrier, &refused);
            scope.spawn(move || {
                block_on(async move {
                    for round in 0..ROUNDS {
                        let number = round * WRITERS + writer;
                        let bytes = vec![number as u8 + 1; span];
                        barrier.wait();
                        let written = file.write_at((number * span) as u64, &bytes).await;
                        if let Err(err) = written {
                            refused.lock().unwrap().push(err.to_string());
                        }
                    }
                });
            });
        }
    });
    let refused = refused.into_inner().unwrap();
    let (count, first) = (refused.len(), refused.first());
    assert!(count == 0, "REFUSED WRITES: {count}, the first: {first:?}");

    block_on(async {
        for number in 0..WRITERS * ROUNDS {
            let read = file.read_at((number * span) as u64, span).await.unwrap();
            let byte = number as u8 + 1;
            assert!(read.iter().all(|b| *b == byte), "WRONG BYTES in {number}");
        }
    });
}
