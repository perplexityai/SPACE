//! Tests of what the freeze of a seal does to the other callers of the ranges, and of the
//! digest of a seal whose index takes more than one write. They are not in the ported
//! source.

use super::port_readwrite_open::{BLOCK, MIB, Upper, assert_message, refused};
use super::port_readwrite_write::LAYOUTS;
use super::port_seal_guards::{ends, poll_once, run_a_while};
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, RwLayout, undo_unfinished_seal};
use crate::lsmt_index::format::HeaderTrailer;
use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use zerocopy::FromBytes;

const LEN: usize = 4096;
const LIMIT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum Call {
    Read,
    Write,
    Sync,
}

/// What a `Gate` knows of one kind of call.
#[derive(Default)]
struct Door {
    hold_next: AtomicUsize,
    made: AtomicUsize,
    reached: Notify,
    release: Notify,
}

/// A file whose next call of one kind can be held. Each kind is let go by itself, so two
/// held calls do not depend on the order in which they came.
struct Gate {
    inner: Arc<LocalFile>,
    doors: [Door; 3],
}

impl Gate {
    fn new(inner: Arc<LocalFile>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            doors: Default::default(),
        })
    }

    fn door(&self, call: Call) -> &Door {
        &self.doors[call as usize]
    }

    fn hold_next(&self, call: Call) {
        self.door(call).hold_next.store(1, Ordering::SeqCst);
    }

    async fn pass(&self, call: Call) {
        let door = self.door(call);
        door.made.fetch_add(1, Ordering::SeqCst);
        if door.hold_next.swap(0, Ordering::SeqCst) == 1 {
            door.reached.notify_one();
            door.release.notified().await;
        }
    }

    fn made(&self, call: Call) -> usize {
        self.door(call).made.load(Ordering::SeqCst)
    }

    async fn reached(&self, call: Call) {
        ends(
            self.door(call).reached.notified(),
            "the held call was not made",
        )
        .await;
    }

    fn let_go(&self, call: Call) {
        self.door(call).release.notify_one();
    }

    /// Takes back a `hold_next` that no call has met.
    fn hold_none(&self, call: Call) {
        self.door(call).hold_next.store(0, Ordering::SeqCst);
    }
}

#[async_trait]
impl VirtualFile for Gate {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.pass(Call::Read).await;
        self.inner.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.pass(Call::Write).await;
        self.inner.write_at(offset, data).await
    }

    async fn size(&self) -> Result<u64> {
        self.inner.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.inner.truncate(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.pass(Call::Sync).await;
        self.inner.sync().await
    }
}

/// An upper with block 0 written, open through a gate on its data file.
async fn written(layout: RwLayout) -> (Upper, Arc<Gate>, Arc<LSMTFile>) {
    let upper = Upper::created(layout, MIB).await;
    let data = Gate::new(upper.data.clone());
    let file = LSMTFile::open(data.clone(), Some(upper.index.clone()), None, vec![])
        .await
        .unwrap();
    file.write_at(0, &[1; LEN]).await.unwrap();
    (upper, data, Arc::new(file))
}

async fn whole(file: &LocalFile) -> Bytes {
    let size = usize::try_from(file.size().await.unwrap()).unwrap();
    file.read_at(0, size).await.unwrap()
}

/// A read in flight holds the range of block 0, a stack waits for it and a second read
/// waits behind the stack. The seal that comes then must wake that second read: nothing
/// else does while the first read and the seal are held. A log upper registers no range for
/// a read, so it is not here.
#[tokio::test]
async fn a_seal_wakes_the_reads_that_wait_behind_a_waiting_caller() {
    for layout in [RwLayout::HybridLogStructured, RwLayout::Sparse] {
        let (_upper, data, file) = written(layout).await;
        data.hold_next(Call::Read);
        let reader = file.clone();
        let first = tokio::spawn(async move { reader.read_at(0, LEN).await });
        data.reached(Call::Read).await;
        let reads = data.made(Call::Read);
        let mut stack = Box::pin(file.hold_for_stack());
        assert!(poll_once(stack.as_mut()).is_pending(), "{layout:?}");
        let mut second = Box::pin(file.read_at(0, LEN));
        assert!(run_a_while(&mut second).await.is_none(), "{layout:?}");
        assert_eq!(
            data.made(Call::Read),
            reads,
            "{layout:?}: it reached the file"
        );

        data.hold_next(Call::Write);
        let sealer = file.clone();
        let seal = tokio::spawn(async move { sealer.close_seal().await });
        data.reached(Call::Write).await;

        let read = ends(second, "the read behind the waiting caller").await;
        assert!(read.unwrap().iter().all(|&b| b == 1), "{layout:?}");
        assert!(!first.is_finished(), "{layout:?}");
        assert!(!seal.is_finished(), "{layout:?}");

        data.let_go(Call::Read);
        ends(first, "the first read").await.unwrap().unwrap();
        data.let_go(Call::Write);
        ends(seal, "the seal").await.unwrap().unwrap();
        drop(ends(stack, "the stack").await);
    }
}

/// `call` is polled while the seal is at its first write. It takes every range and then, for
/// a stack, the lock of `sync`; a `sync` that ends shows that the lock is free, so the call
/// waits for the ranges, which only the freeze of the seal keeps from it.
async fn waits_for_the_seal<F>(
    file: &Arc<LSMTFile>,
    data: &Gate,
    mut call: Pin<Box<F>>,
) -> F::Output
where
    F: Future,
{
    data.hold_next(Call::Write);
    let sealer = file.clone();
    let seal = tokio::spawn(async move { sealer.close_seal().await });
    data.reached(Call::Write).await;

    assert!(
        poll_once(call.as_mut()).is_pending(),
        "passed during a seal"
    );
    ends(file.sync(), "a sync during the seal").await.unwrap();
    assert!(
        run_a_while(&mut call).await.is_none(),
        "passed during a seal"
    );
    assert!(!seal.is_finished());

    data.let_go(Call::Write);
    ends(seal, "the seal").await.unwrap().unwrap();
    ends(call, "the call after the seal").await
}

#[tokio::test]
async fn a_caller_that_takes_every_range_does_not_pass_while_a_seal_runs() {
    for layout in LAYOUTS {
        let (_upper, data, file) = written(layout).await;
        drop(waits_for_the_seal(&file, &data, Box::pin(file.hold_for_stack())).await);

        let (_upper, data, file) = written(layout).await;
        let stopped = waits_for_the_seal(&file, &data, Box::pin(file.stop_writes_if_unwritten()));
        assert!(!stopped.await.unwrap(), "{layout:?}");
    }
}

/// A `sync_for_undo` that is past its wait for the write tasks when a seal starts, and so
/// waits for the ranges. A held `sync` keeps the seal between its freeze and its task, which
/// is what makes this order. The call must answer only after the seal, with the refusal of
/// a sealed file and so with no length, and the lengths from before the seal must still take
/// every byte of the seal off.
#[tokio::test]
async fn sync_for_undo_during_a_seal_waits_for_it_and_gives_no_length() {
    for layout in LAYOUTS {
        let (upper, data, file) = written(layout).await;
        let (data_len, index_len) = file.sync_for_undo(LIMIT).await.unwrap();
        let data_before = whole(&upper.data).await;
        let index_before = whole(&upper.index).await;

        data.hold_next(Call::Sync);
        let syncer = file.clone();
        let sync = tokio::spawn(async move { syncer.sync().await });
        data.reached(Call::Sync).await;
        let sealer = file.clone();
        let mut seal = Box::pin(async move { sealer.close_seal().await });
        assert!(poll_once(seal.as_mut()).is_pending());
        assert!(file.writes_are_frozen());
        let measurer = file.clone();
        let mut late = Box::pin(tokio::task::unconstrained(async move {
            measurer.sync_for_undo(LIMIT).await
        }));
        assert!(poll_once(late.as_mut()).is_pending());

        data.hold_next(Call::Write);
        data.let_go(Call::Sync);
        ends(sync, "the sync").await.unwrap().unwrap();
        // A call that got the ranges would sync next: hold that sync until the seal has
        // written a part.
        data.hold_next(Call::Sync);
        let syncs = data.made(Call::Sync);
        let seal = tokio::spawn(seal);
        let mut late = tokio::spawn(late);
        data.reached(Call::Write).await;
        data.hold_next(Call::Write);
        data.let_go(Call::Write);
        data.reached(Call::Write).await;
        let part = upper.data.size().await.unwrap();
        assert!(part > data_len, "{layout:?}: no part of the seal is there");

        // A call that got the ranges is at that sync: let it end while the seal holds its
        // second write, so that its answer is from this moment.
        let early = if data.made(Call::Sync) > syncs {
            data.let_go(Call::Sync);
            Some(ends(&mut late, "a call that passed the freeze").await)
        } else {
            assert!(run_a_while(&mut late).await.is_none(), "{layout:?}");
            // The next sync is that of the seal.
            data.hold_none(Call::Sync);
            None
        };
        data.let_go(Call::Write);
        ends(seal, "the seal").await.unwrap().unwrap();
        let answer = match early {
            Some(answer) => answer,
            None => ends(late, "the late call").await,
        };
        if let Ok((len, _)) = answer.as_ref().unwrap() {
            panic!("{layout:?}: a length of {len} during a seal, {data_len} before it");
        }
        assert_message(
            &refused(answer.unwrap()),
            "sync_for_undo: the file is sealed",
        );

        let index = index_len.map(|_| upper.index.clone() as Arc<dyn VirtualFile>);
        let undone = undo_unfinished_seal(upper.data.clone(), index, data_len, index_len).await;
        assert!(undone.unwrap(), "{layout:?}");
        assert!(whole(&upper.data).await == data_before, "{layout:?}: data");
        assert!(
            whole(&upper.index).await == index_before,
            "{layout:?}: index"
        );
    }
}

/// An index of more records than one write of a seal holds goes out in pieces, and each
/// piece goes into the digest at its own place. The upper is empty when it is open, so it
/// keeps a digest of its data file.
#[tokio::test]
async fn the_digest_of_a_seal_with_an_index_in_pieces_is_that_of_the_file() {
    const RECORDS: u64 = 70_000;
    let upper = Upper::created(RwLayout::LogStructured, 1024 * MIB).await;
    let file = upper.open(vec![]).await.unwrap();
    // Every second block, so that no two records join.
    for n in 0..RECORDS {
        file.write_at(2 * n * BLOCK, &[1; LEN]).await.unwrap();
    }

    let descriptor = file.close_seal().await.unwrap();

    let bytes = whole(&upper.data).await;
    let (trailer, _) = HeaderTrailer::read_from_prefix(&bytes[bytes.len() - LEN..]).unwrap();
    assert_eq!(trailer.index_size.get(), RECORDS);
    let descriptor = descriptor.expect("the seal gave no digest");
    let digest: String = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(descriptor.digest, format!("sha256:{digest}"));
    assert_eq!(descriptor.size, bytes.len() as u64);
}
