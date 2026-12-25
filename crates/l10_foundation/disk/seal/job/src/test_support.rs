//! Made-up volumes, layers and names shared by the tests.

use std::os::unix::fs::MetadataExt as _;

use tempfile::TempDir;
use uuid::Uuid;

use crate::file::{self, Loaded};
use crate::queue::{Entry, Row};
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

pub(crate) fn order(text: &str) -> PointOrder {
    PointOrder::new(text).unwrap()
}

/// A name of sandbox 1 with the order "1".
pub(crate) fn point(text: &str, layer: Option<LayerId>) -> NewPoint {
    NewPoint {
        sandbox: sandbox(1),
        name: name(text),
        order: order("1"),
        layer,
    }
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

/// A replaced file is a new inode, so an unchanged one means no write.
pub(crate) fn inode(temporary: &TempDir) -> u64 {
    std::fs::metadata(temporary.path().join(crate::file::FILE_NAME))
        .unwrap()
        .ino()
}
