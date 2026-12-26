//! Made-up volumes, layers and names shared by the tests.

use std::cell::RefCell;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt as _;

use tempfile::TempDir;
use uuid::Uuid;

use crate::file::{self, Loaded};
use crate::queue::{Entry, Job, PointEntry, Row};
use crate::{
    Durability, JobDir, LayerId, LocalLayer, NewPoint, PointName, PointOrder, SandboxId, VolumeId,
    VolumeInput,
};

/// A made-up wall-clock time in milliseconds.
pub(crate) const NOW: u64 = 1_700_000_000_000;
pub(crate) const VOLUME: VolumeId = VolumeId::new(Uuid::from_u128(0x5eed));

pub(crate) fn id(number: u128) -> LayerId {
    LayerId::new(Uuid::from_u128(number))
}

pub(crate) fn layer(number: u128) -> LocalLayer {
    LocalLayer {
        id: id(number),
        home: VOLUME,
        size: 4096 + u64::try_from(number).unwrap(),
        file_name: format!("layer-{number}"),
    }
}

pub(crate) fn sandbox(number: u128) -> SandboxId {
    SandboxId::new(Uuid::from_u128(number))
}

pub(crate) fn order(number: u64) -> PointOrder {
    PointOrder::new(number)
}

/// A name of sandbox 1 with the order "1".
pub(crate) fn point(text: &str, layer: Option<LayerId>) -> NewPoint {
    NewPoint {
        sandbox: sandbox(1),
        name: name(text),
        order: order(1),
        layer,
    }
}

/// [`point`] with another order.
pub(crate) fn point_at(number: u64, text: &str, layer: Option<LayerId>) -> NewPoint {
    NewPoint {
        order: order(number),
        ..point(text, layer)
    }
}

/// The entry `note` queues for a name that belongs to no layer. Tests that need
/// a long queue build it from these: each call of `note` measures the whole
/// queue, so a thousand calls are slow.
pub(crate) fn waiting_entry(new: NewPoint) -> Entry {
    Entry::Point(PointEntry {
        sandbox: new.sandbox,
        name: new.name,
        order: new.order,
        layer: new.layer,
        own: false,
    })
}

/// Writes a job with `count` names "p0", "p1" and so on waiting, as that many
/// calls of `note` would leave it, in one write.
pub(crate) fn fill_with_names(dir: &JobDir, input: &VolumeInput<'_>, count: usize) {
    let waiting = |number: usize| waiting_entry(point(&format!("p{number}"), None));
    let job = Job {
        queue: (0..count).map(waiting).collect(),
        ..Job::default()
    };
    file::store(dir, input.volume, input.bind_counter, job).unwrap();
}

pub(crate) fn input(layers: &[LocalLayer]) -> VolumeInput<'_> {
    VolumeInput {
        volume: VOLUME,
        bind_counter: 3,
        node_counter: 7,
        list_version: 11,
        layers,
    }
}

pub(crate) fn name(text: &str) -> PointName {
    PointName::new(text).unwrap()
}

pub(crate) fn job_dir() -> (TempDir, JobDir) {
    let temporary = tempfile::tempdir().unwrap();
    let dir = JobDir::open(temporary.path(), Durability::Ephemeral).unwrap();
    (temporary, dir)
}

/// Marks rows as in by editing the file; no public call does this yet.
pub(crate) fn set_rows_in(dir: &JobDir, input: &VolumeInput<'_>, ids: &[LayerId]) {
    let loaded = file::load(dir, input.volume, input.bind_counter).unwrap();
    let Loaded::Job(mut job) = loaded else {
        panic!("the file is unreadable");
    };
    for entry in &mut job.queue {
        if let Entry::Layer(layer) = entry
            && ids.contains(&layer.id)
        {
            layer.row = Row::In;
        }
    }
    file::store(dir, input.volume, input.bind_counter, job).unwrap();
}

thread_local! {
    static SYNCED: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

/// Keeps what was synced after a read.
pub(crate) fn record_sync(file: &File) -> io::Result<()> {
    let inode = file.metadata()?.ino();
    SYNCED.with_borrow_mut(|synced| synced.push(inode));
    Ok(())
}

/// The inodes synced on this thread since the last time this was asked.
pub(crate) fn take_synced() -> Vec<u64> {
    SYNCED.with_borrow_mut(std::mem::take)
}

/// A replaced file is a new inode, so an unchanged one means no write.
pub(crate) fn inode(temporary: &TempDir) -> u64 {
    std::fs::metadata(temporary.path().join(crate::file::FILE_NAME))
        .unwrap()
        .ino()
}
