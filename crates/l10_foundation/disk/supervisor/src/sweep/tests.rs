//! Tests of the removal that the start runs. Every value is made up.

use crate::sync::tests::error_lines;
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use pplx_space_disk_record::{
    FLUSH_FAILED_FILE, FailReason, LOCK_FILE, Layer, LocalFile, NewWrite, PENDING_FILE, Phase,
    RECORD_DELETED_FILE, RECORD_FILE, Record, RecordDir, RecordError,
};
use tokio::sync::Notify;
use uuid::Uuid;

use super::{Kept, KeptReason, Left, StartReport};
use crate::stand_in::{BOOT, How, Rig, device, lock};
use crate::supervisor::{Step, UNLOOKABLE};
use crate::{
    DeviceEnd, Error, ForgetMode, Host as _, MgrSpec, StopMode, Supervisor, VolumeSpec, Why,
};

mod mounts;

const EARLIER: &str = "boot-z";

/// Writes the record of `spec`, as a supervisor under `boot` left it.
fn record_of(rig: &Rig, spec: &VolumeSpec, boot: &str, phase: Phase) {
    let record = Record {
        boot_id: boot.to_owned(),
        volume_id: spec.id.to_string(),
        holder: spec.holder.clone(),
        bind_counter: spec.bind_counter,
        list_version: spec.list_version,
        node_counter: spec.node_counter,
        serve_counter: spec.serve_counter,
        layers: spec.layers.clone(),
        write: spec.write.clone(),
        device_id: 7,
        owner_tag: 55,
        phase,
        at_rest: phase == Phase::Stopping,
        flushed_at_stop: false,
        file_system_made: true,
        writes_in_doubt: false,
        rest_asked: false,
        recoveries: Vec::new(),
        deleted: false,
        coming_write: None,
        held_seal: None,
    };
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.create(&record).unwrap();
    // A layer that the list names by its key alone came from the store, so
    // these records mark it.
    let by_key = |layer: &&Layer| layer.local.is_none() && layer.key.is_some();
    for layer in spec.layers.iter().filter(by_key) {
        mark_stored(rig, spec, layer.id);
    }
}

/// Marks a layer of the record of `spec` as stored.
fn mark_stored(rig: &Rig, spec: &VolumeSpec, layer: Uuid) {
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    let record = dir.read_of_any_boot().unwrap().unwrap();
    let identity = record.identity();
    dir.set_layer_stored(&identity, layer, "key-1").unwrap();
}

/// Changes the record of `spec` on disk.
fn edit(rig: &Rig, spec: &VolumeSpec, change: impl FnOnce(&mut Record)) {
    let path = rig.config.directory_of(spec.id).join(RECORD_FILE);
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    let mut record = dir.read_of_any_boot().unwrap().unwrap();
    change(&mut record);
    std::fs::remove_file(path).unwrap();
    // A create takes no mark, so each one is written again after it.
    let marked: Vec<Uuid> = record
        .layers
        .iter()
        .filter(|layer| layer.stored)
        .map(|layer| layer.id)
        .collect();
    for layer in &mut record.layers {
        layer.stored = false;
    }
    dir.create(&record).unwrap();
    for layer in marked {
        mark_stored(rig, spec, layer);
    }
}

/// A volume with its write file and a record of an earlier boot.
fn stale(rig: &Rig, number: u128) -> VolumeSpec {
    let mut spec = rig.spec(number);
    stored(rig, &mut spec);
    record_of(rig, &spec, EARLIER, Phase::Stopping);
    spec
}

/// Gives `spec` a sealed layer with a local file and no key.
fn sealed(rig: &Rig, spec: &mut VolumeSpec) {
    let id = Uuid::from_u128(77);
    let local = LocalFile {
        file: "layer.sealed".to_owned(),
        digest: None,
    };
    std::fs::write(rig.config.directory_of(spec.id).join(&local.file), b"layer").unwrap();
    spec.write.parent = Some(id);
    spec.layers = vec![Layer {
        id,
        size: 5,
        key: None,
        stored: false,
        object: None,
        local: Some(local),
    }];
}

/// Gives `spec` a layer that the list names by its key alone.
fn stored(rig: &Rig, spec: &mut VolumeSpec) {
    sealed(rig, spec);
    let local = spec.layers[0].local.take().unwrap();
    std::fs::remove_file(rig.config.directory_of(spec.id).join(local.file)).unwrap();
    spec.layers[0].key = Some("key-1".to_owned());
}

/// Every path under `top` with the bytes of each file, sorted. No symlink is
/// followed.
fn under(top: PathBuf) -> Vec<(PathBuf, Vec<u8>)> {
    let (mut found, mut open) = (Vec::new(), vec![top]);
    while let Some(directory) = open.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let (path, kind) = (entry.path(), entry.file_type().unwrap());
            let bytes = if kind.is_file() {
                std::fs::read(&path).unwrap()
            } else {
                Vec::new()
            };
            if kind.is_dir() {
                open.push(path.clone());
            }
            found.push((path, bytes));
        }
    }
    found.sort();
    found
}

/// Runs `hook` in each step that removes one entry.
fn before_removal(
    supervisor: &Supervisor,
    hook: impl Fn() -> io::Result<()> + Send + Sync + 'static,
) {
    let slot = supervisor.inner.before_removal.lock();
    *slot.unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(hook));
}

/// Waits until `done` says so.
async fn until(done: impl Fn() -> bool) {
    let waited = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let limit = Duration::from_secs(10);
    tokio::time::timeout(limit, waited).await.unwrap();
}

fn report(removed: &[Uuid], kept: &[(Uuid, KeptReason)], no_record: usize) -> StartReport {
    let entry = |(volume, reason): &(Uuid, KeptReason)| Kept {
        volume: *volume,
        reason: reason.clone(),
        bytes: None,
    };
    StartReport {
        removed: removed.to_vec(),
        kept: kept.iter().map(entry).collect(),
        left: Vec::new(),
        no_record,
    }
}

/// The report of a start without the sizes, which hang on the file system.
/// Each kept tree has one.
async fn started(supervisor: &Supervisor) -> StartReport {
    let mut report = supervisor.start().await.unwrap();
    for kept in &mut report.kept {
        assert!(kept.bytes.take().is_some(), "{kept:?}");
    }
    report
}

#[tokio::test]
async fn the_start_removes_the_tree_of_another_boot_before_it_serves_anything() {
    let rig = Rig::new();
    let old = stale(&rig, 1);
    let (supervisor, _) = rig.opened().await;
    // The removal is held at the question whether the program runs.
    rig.host.hold_state.store(true, SeqCst);
    let starting = {
        let supervisor = supervisor.clone();
        tokio::spawn(async move { supervisor.start().await })
    };
    until(|| lock(&rig.log).iter().any(|call| call == "state")).await;
    for spec in [old.clone(), Rig::bare(2)] {
        let served = supervisor.serve(spec.clone()).await;
        assert!(matches!(served, Err(Error::NotStarted { volume }) if volume == spec.id));
    }
    rig.host.hold_state.store(false, SeqCst);
    rig.host.release.notify_one();
    let first = starting.await.unwrap().unwrap();
    assert_eq!(first, report(&[old.id], &[], 0));
    assert!(!rig.config.directory_of(old.id).exists());
    let again = rig.spec(1);
    assert_eq!(supervisor.serve(again).await.unwrap(), device(7));
    assert_eq!(supervisor.start().await.unwrap(), first);
}

#[tokio::test]
async fn a_layer_sealed_in_an_earlier_boot_is_neither_uploaded_nor_committed() {
    let rig = Rig::new();
    let mut removed = rig.spec(1);
    stored(&rig, &mut removed);
    record_of(&rig, &removed, EARLIER, Phase::Stopping);
    // The second tree stays, because its program still runs.
    let mut stays = rig.spec(2);
    phantom(&rig, stays.id).await;
    sealed(&rig, &mut stays);
    record_of(&rig, &stays, EARLIER, Phase::Serving);
    let mut current = rig.spec(3);
    sealed(&rig, &mut current);
    record_of(&rig, &current, BOOT, Phase::Stopping);
    let (supervisor, _) = rig.opened().await;
    // Uploads and commits take their work from `local_layers` only.
    let uploaded = Mutex::new(Vec::new());
    let upload = async |volume: Uuid| {
        let layers = supervisor.local_layers(volume).await?;
        lock(&uploaded).extend(layers);
        Ok::<_, Error>(())
    };
    for spec in [&removed, &stays, &current] {
        let early = upload(spec.id).await;
        assert!(matches!(early, Err(Error::NotStarted { volume }) if volume == spec.id));
    }
    supervisor.start().await.unwrap();
    upload(removed.id).await.unwrap();
    let other = upload(stays.id).await;
    assert!(matches!(other, Err(Error::OtherBoot { volume }) if volume == stays.id));
    assert_eq!(*lock(&uploaded), []);
    // A layer of this boot is given out.
    upload(current.id).await.unwrap();
    assert_eq!(*lock(&uploaded), current.layers);
}

#[tokio::test]
async fn a_removal_that_stops_after_any_entry_leaves_a_tree_that_is_stale_again() {
    for allowed in 0.. {
        let rig = Rig::new();
        let mut spec = rig.spec(1);
        stored(&rig, &mut spec);
        record_of(&rig, &spec, EARLIER, Phase::Stopping);
        let directory = rig.config.directory_of(spec.id);
        std::fs::create_dir(directory.join("more")).unwrap();
        std::os::unix::fs::symlink("part", directory.join("more/part")).unwrap();
        let (supervisor, _) = rig.opened().await;
        let done = AtomicUsize::new(0);
        before_removal(&supervisor, move || {
            if done.fetch_add(1, Ordering::SeqCst) < allowed {
                Ok(())
            } else {
                Err(io::Error::other("a test stops here"))
            }
        });
        let first = supervisor.start().await.unwrap();
        if first.removed == [spec.id] {
            // Two entries of the directory, the record, the lock file and
            // the directory.
            assert_eq!(allowed, 5);
            break;
        }
        assert_eq!(first.kept.len(), 1, "after {allowed}");
        let has_record = directory.join(RECORD_FILE).exists();
        if has_record {
            let read = RecordDir::open(&directory).unwrap().read(BOOT);
            assert!(matches!(read, Err(RecordError::OtherBoot)));
        } else {
            let names = under(directory.clone());
            let only_lock = names.iter().all(|(path, _)| path.ends_with(LOCK_FILE));
            assert!(only_lock, "after {allowed}: {names:?}");
        }
        let (next, _) = rig.opened().await;
        let second = started(&next).await;
        let finished = if has_record {
            report(&[spec.id], &[], 0)
        } else {
            report(&[], &[], 1)
        };
        assert_eq!(second, finished, "after {allowed}");
        assert_eq!(directory.exists(), !has_record, "after {allowed}");
    }
}

#[tokio::test]
async fn a_tree_with_an_unreadable_record_is_left_byte_for_byte_and_listed() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    let record = rig.config.directory_of(spec.id).join(RECORD_FILE);
    std::fs::write(record, b"{\"version\":1").unwrap();
    std::fs::create_dir(rig.config.volumes_root.join("other")).unwrap();
    let before = under(rig.config.volumes_root.clone());
    let (supervisor, _) = rig.opened().await;
    let started = supervisor.start().await.unwrap();
    let names: Vec<_> = started.left.iter().map(|left| left.name.clone()).collect();
    assert_eq!(names, [spec.id.to_string(), "other".to_owned()]);
    assert_eq!((started.removed, started.no_record), (Vec::new(), 0));
    assert_eq!(under(rig.config.volumes_root.clone()), before);
}

#[tokio::test]
async fn a_tree_of_this_boot_is_never_removed() {
    let rig = Rig::new();
    let phases = [
        Phase::Starting,
        Phase::Serving,
        Phase::Stopping,
        Phase::Failed(FailReason::TriesUsedUp),
    ];
    for (number, phase) in (1..).zip(phases) {
        record_of(&rig, &rig.spec(number), BOOT, phase);
    }
    let before = under(rig.config.volumes_root.clone());
    let (supervisor, _) = rig.opened().await;
    assert_eq!(supervisor.start().await.unwrap(), report(&[], &[], 0));
    assert_eq!(under(rig.config.volumes_root.clone()), before);
}

/// A program of the volume runs at the host and has no socket. It is made
/// before the volume has a record.
async fn phantom(rig: &Rig, volume: Uuid) {
    *lock(&rig.host.how) = How::Phantom;
    let spec = MgrSpec {
        volume,
        directory: rig.config.directory_of(volume),
        socket: rig.config.socket_of(volume),
        device_id: 0,
        owner_tag: 0,
        boot_id: BOOT.to_owned(),
    };
    rig.host.start(&spec).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_tree_whose_program_still_runs_or_whose_host_is_silent_is_left() {
    let fails = "the host could not say: a made-up failure";
    let silent = "the host could not say: no answer within the limit";
    let cases = [
        (true, false, false, "volume {}: the program still runs"),
        (false, true, false, fails),
        (false, false, true, silent),
    ];
    for (runs, fail_state, mute, why) in cases {
        let rig = Rig::new();
        let spec = rig.spec(1);
        if runs {
            phantom(&rig, spec.id).await;
        }
        record_of(&rig, &spec, EARLIER, Phase::Serving);
        rig.host.fail_state.store(fail_state, SeqCst);
        rig.host.mute.store(mute, SeqCst);
        let before = under(rig.config.volumes_root.clone());
        let (supervisor, _) = rig.opened().await;
        let detail = why.replace("{}", &spec.id.to_string());
        let kept = KeptReason::ProgramNotGone { detail };
        let expected = report(&[], &[(spec.id, kept)], 0);
        assert_eq!(started(&supervisor).await, expected);
        assert_eq!(under(rig.config.volumes_root.clone()), before);
    }
}

#[tokio::test]
async fn a_removal_follows_no_symlink_out_of_the_tree() {
    let rig = Rig::new();
    let outside = rig.temp.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("kept"), b"kept").unwrap();
    let spec = stale(&rig, 1);
    let directory = rig.config.directory_of(spec.id);
    std::fs::create_dir(directory.join("more")).unwrap();
    for link in ["link", "more/link"] {
        std::os::unix::fs::symlink(&outside, directory.join(link)).unwrap();
    }
    // A link with a volume's name is not a volume's directory.
    let linked = rig.config.directory_of(Uuid::from_u128(2));
    std::os::unix::fs::symlink(&outside, &linked).unwrap();
    let before = under(outside.clone());
    let (supervisor, _) = rig.opened().await;
    let started = supervisor.start().await.unwrap();
    assert_eq!(started.removed, [spec.id]);
    assert_eq!(under(outside), before);
    assert!(!directory.exists() && linked.is_symlink());
}

#[tokio::test]
async fn an_entry_with_the_records_name_deeper_in_a_tree_is_removed_too() {
    let rig = Rig::new();
    let spec = stale(&rig, 1);
    // Only the record and the lock file at the top of the tree stay to the end.
    let directory = rig.config.directory_of(spec.id);
    let deeper = directory.join("more");
    std::fs::create_dir(&deeper).unwrap();
    for name in [RECORD_FILE, LOCK_FILE] {
        std::os::unix::fs::symlink("nothing", deeper.join(name)).unwrap();
    }
    // Neither a socket nor a write of the record that did not end is a layer.
    let _socket = UnixListener::bind(directory.join("socket")).unwrap();
    std::fs::write(directory.join(PENDING_FILE), b"half").unwrap();
    let (supervisor, _) = rig.opened().await;
    let started = supervisor.start().await.unwrap();
    assert_eq!(started, report(&[spec.id], &[], 0));
    assert!(!directory.exists());
}

#[tokio::test]
async fn a_tree_whose_record_names_a_layer_with_no_key_is_kept_and_listed() {
    let rig = Rig::new();
    let mut spec = rig.spec(1);
    sealed(&rig, &mut spec);
    record_of(&rig, &spec, EARLIER, Phase::Serving);
    let before = under(rig.config.volumes_root.clone());
    let (supervisor, _) = rig.opened().await;
    let expected = report(&[], &[(spec.id, KeptReason::LayerNoKey)], 0);
    assert_eq!(started(&supervisor).await, expected);
    assert_eq!(under(rig.config.volumes_root.clone()), before);
}

#[tokio::test]
async fn a_tree_of_another_boot_is_removed_only_when_no_part_of_it_can_be_the_only_copy() {
    let rig = Rig::new();
    let (mut removed, mut kept) = (Vec::new(), Vec::new());
    let at_rest = rig.spec(1);
    record_of(&rig, &at_rest, EARLIER, Phase::Stopping);
    edit(&rig, &at_rest, |record| {
        (record.at_rest, record.flushed_at_stop) = (true, false);
    });
    let mut by_key = rig.spec(3);
    stored(&rig, &mut by_key);
    record_of(&rig, &by_key, EARLIER, Phase::Stopping);
    removed.push(by_key.id);
    // With no layer the write file is the only copy.
    kept.push((at_rest.id, KeptReason::NoLayer));
    // A key without the mark says nothing of the store.
    let mut unmarked = rig.spec(15);
    stored(&rig, &mut unmarked);
    record_of(&rig, &unmarked, EARLIER, Phase::Stopping);
    edit(&rig, &unmarked, |record| record.layers[0].stored = false);
    kept.push((unmarked.id, KeptReason::LayerNotProvenStored));
    // A file of a layer that is marked as stored is a copy, and goes.
    let mut copy = rig.spec(13);
    sealed(&rig, &mut copy);
    record_of(&rig, &copy, EARLIER, Phase::Stopping);
    mark_stored(&rig, &copy, copy.layers[0].id);
    removed.push(copy.id);
    // One layer that is not marked keeps the tree of all of them.
    let mut half = rig.spec(14);
    sealed(&rig, &mut half);
    let second = Layer {
        id: Uuid::from_u128(78),
        key: Some("key-2".to_owned()),
        local: Some(LocalFile {
            file: "layer.second".to_owned(),
            digest: None,
        }),
        ..half.layers[0].clone()
    };
    let file = rig.config.directory_of(half.id).join("layer.second");
    std::fs::write(file, b"layer").unwrap();
    half.write.parent = Some(second.id);
    half.layers.push(second);
    record_of(&rig, &half, EARLIER, Phase::Stopping);
    mark_stored(&rig, &half, half.layers[0].id);
    kept.push((half.id, KeptReason::LayerNotProvenStored));
    // A good last flush and no rest: the write file may hold the only copy,
    // also when every layer is named by its key alone.
    let flushed = rig.spec(2);
    let mut flushed_keyed = rig.spec(12);
    stored(&rig, &mut flushed_keyed);
    for spec in [&flushed, &flushed_keyed] {
        record_of(&rig, spec, EARLIER, Phase::Stopping);
        edit(&rig, spec, |record| {
            (record.at_rest, record.flushed_at_stop) = (false, true);
        });
        kept.push((spec.id, KeptReason::WriteFileNotSealed));
    }
    // A key that a seal took says nothing of the store.
    let mut sealed_here = rig.spec(4);
    sealed(&rig, &mut sealed_here);
    sealed_here.layers[0].key = Some("key-1".to_owned());
    record_of(&rig, &sealed_here, EARLIER, Phase::Stopping);
    kept.push((sealed_here.id, KeptReason::LayerNotProvenStored));
    let unknown = [
        Phase::Starting,
        Phase::Serving,
        Phase::Stopping,
        Phase::Failed(FailReason::TriesUsedUp),
    ];
    for (number, phase) in (5..).zip(unknown) {
        let spec = rig.spec(number);
        record_of(&rig, &spec, EARLIER, phase);
        edit(&rig, &spec, |record| {
            (record.at_rest, record.flushed_at_stop) = (false, false);
        });
        kept.push((spec.id, KeptReason::FlushNotKnown));
    }
    let failed = rig.spec(9);
    record_of(
        &rig,
        &failed,
        EARLIER,
        Phase::Failed(FailReason::FlushFailed),
    );
    kept.push((failed.id, KeptReason::FlushFailed));
    let marked = stale(&rig, 10);
    let mark = rig.config.directory_of(marked.id).join(FLUSH_FAILED_FILE);
    std::fs::write(mark, b"").unwrap();
    kept.push((marked.id, KeptReason::FlushFailed));
    let unlooked = stale(&rig, 11);
    lock(&UNLOOKABLE).push(rig.config.directory_of(unlooked.id));
    kept.push((unlooked.id, KeptReason::MarkNotLooked));
    let trees = |rig: &Rig| -> Vec<_> {
        let kept = kept.iter();
        kept.map(|(volume, _)| under(rig.config.directory_of(*volume)))
            .collect()
    };
    let before = trees(&rig);
    let (supervisor, _) = rig.opened().await;
    let mut listed = kept.clone();
    listed.sort_by_key(|(volume, _)| *volume);
    assert_eq!(started(&supervisor).await, report(&removed, &listed, 0));
    assert_eq!(trees(&rig), before);
    // A kept tree whose flush failed says so, not only that it is old.
    let said_failed = |error: &Error| {
        let failed = RecordError::VolumeFailed(FailReason::FlushFailed).to_string();
        matches!(error, Error::Record { source, .. } if source.to_string() == failed)
    };
    for volume in [failed.id, marked.id] {
        let layers = supervisor.local_layers(volume).await.unwrap_err();
        assert!(said_failed(&layers), "{layers:?}");
    }
    let served = supervisor.serve(marked.clone()).await.unwrap_err();
    assert!(said_failed(&served), "{served:?}");
    let old = supervisor.local_layers(sealed_here.id).await;
    assert!(matches!(old, Err(Error::OtherBoot { .. })), "{old:?}");
}

#[tokio::test]
async fn the_size_of_a_kept_tree_is_the_space_of_its_own_entries() {
    let rig = Rig::new();
    let outside = rig.temp.path().join("outside");
    std::fs::write(&outside, vec![1; 1 << 20]).unwrap();
    let mut expected = Vec::new();
    for number in [1, 2] {
        let spec = rig.spec(number);
        record_of(&rig, &spec, EARLIER, Phase::Serving);
        let directory = rig.config.directory_of(spec.id);
        std::fs::create_dir(directory.join("more")).unwrap();
        std::fs::write(directory.join("more/part"), vec![1; 1 << 16]).unwrap();
        std::fs::hard_link(directory.join("more/part"), directory.join("again")).unwrap();
        std::os::unix::fs::symlink(&outside, directory.join("link")).unwrap();
        expected.push((spec.id, directory));
    }
    let (supervisor, _) = rig.opened().await;
    let report = supervisor.start().await.unwrap();
    let mut total = 0;
    for ((volume, directory), kept) in expected.into_iter().zip(&report.kept) {
        let entries = under(directory.clone()).into_iter().map(|(path, _)| path);
        let mut paths: Vec<_> = entries.collect();
        paths.push(directory);
        let mut seen = std::collections::BTreeMap::new();
        for path in paths {
            let entry = std::fs::symlink_metadata(path).unwrap();
            seen.insert(entry.ino(), entry.blocks() * 512);
        }
        let space: u64 = seen.values().sum();
        assert!((1 << 16..1 << 20).contains(&space), "{space}");
        assert_eq!((kept.volume, kept.bytes), (volume, Some(space)));
        total += space;
    }
    assert_eq!(report.kept_bytes(), Some(total));
    // One tree that was not counted leaves no total.
    let mut uncounted = report;
    uncounted.kept[0].bytes = None;
    assert_eq!(uncounted.kept_bytes(), None);
}

#[tokio::test]
async fn a_tree_with_a_file_that_the_record_does_not_name_is_kept_and_listed() {
    // The last name is the record's, one directory down.
    for name in ["layer.old", "more/part", "more/server.json"] {
        let rig = Rig::new();
        let spec = stale(&rig, 1);
        let file = rig.config.directory_of(spec.id).join(name);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, b"bytes").unwrap();
        let before = under(rig.config.volumes_root.clone());
        let (supervisor, _) = rig.opened().await;
        let expected = report(&[], &[(spec.id, KeptReason::UnnamedFile)], 0);
        assert_eq!(started(&supervisor).await, expected, "{name}");
        assert_eq!(under(rig.config.volumes_root.clone()), before, "{name}");
    }
}

#[tokio::test]
async fn one_tree_that_cannot_be_removed_stops_no_other_volume() {
    let rig = Rig::new();
    let (first, second) = (stale(&rig, 1), stale(&rig, 2));
    let (supervisor, _) = rig.opened().await;
    let done = AtomicUsize::new(0);
    before_removal(&supervisor, move || {
        if done.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(io::Error::other("a made-up failure"))
        } else {
            Ok(())
        }
    });
    let detail = "a made-up failure".to_owned();
    let kept = KeptReason::RemovalFailed { detail };
    let expected = report(&[second.id], &[(first.id, kept)], 0);
    assert_eq!(started(&supervisor).await, expected);
    assert!(rig.config.directory_of(first.id).exists());
    assert!(!rig.config.directory_of(second.id).exists());
    // The door is open, and the tree that stays is still no volume.
    let served = supervisor.serve(first.clone()).await;
    assert!(matches!(served, Err(Error::OtherBoot { volume }) if volume == first.id));
}

#[tokio::test]
async fn a_close_waits_for_the_entry_that_is_removed_and_nothing_is_removed_after_it() {
    let rig = Rig::new();
    let spec = stale(&rig, 1);
    let directory = rig.config.directory_of(spec.id);
    let before = under(directory.clone()).len();
    let (supervisor, _) = rig.opened().await;
    let (entered, in_step) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let released = Mutex::new(released);
    before_removal(&supervisor, move || {
        entered.send(()).unwrap();
        // The sender goes when the test ends, so no thread is left waiting.
        let _ignored = lock(&released).recv();
        Ok(())
    });
    let starting = {
        let supervisor = supervisor.clone();
        tokio::spawn(async move { supervisor.start().await })
    };
    until(|| in_step.try_recv().is_ok()).await;
    let closing = {
        let supervisor = supervisor.clone();
        tokio::spawn(async move { supervisor.close().await })
    };
    until(|| supervisor.inner.usable().is_err()).await;
    assert!(!closing.is_finished());
    release.send(()).unwrap();
    closing.await.unwrap().unwrap();
    assert_eq!(under(directory.clone()).len(), before - 1);
    drop(release);
    assert!(matches!(starting.await.unwrap(), Err(Error::Closed)));
    assert_eq!(under(directory).len(), before - 1);
}

#[tokio::test]
async fn a_directory_with_no_record_is_counted_and_left() {
    let rig = Rig::new();
    rig.spec(1);
    std::fs::create_dir(rig.config.directory_of(Uuid::from_u128(2))).unwrap();
    let before = under(rig.config.volumes_root.clone());
    let (supervisor, _) = rig.opened().await;
    assert_eq!(supervisor.start().await.unwrap(), report(&[], &[], 2));
    assert_eq!(under(rig.config.volumes_root.clone()), before);
}

#[tokio::test]
async fn a_start_whose_caller_went_away_runs_to_its_end() {
    let rig = Rig::new();
    let spec = stale(&rig, 1);
    let (supervisor, _) = rig.opened().await;
    rig.host.hold_state.store(true, SeqCst);
    let starting = {
        let supervisor = supervisor.clone();
        tokio::spawn(async move { supervisor.start().await })
    };
    until(|| lock(&rig.log).iter().any(|call| call == "state")).await;
    starting.abort();
    assert!(starting.await.unwrap_err().is_cancelled());
    rig.host.release.notify_one();
    // No second call of the start: the first one goes on by itself.
    until(|| !rig.config.directory_of(spec.id).exists()).await;
    let again = supervisor.start().await.unwrap();
    assert_eq!(again, report(&[spec.id], &[], 0));
}

#[tokio::test]
async fn a_mark_with_no_record_is_listed_by_name_and_fails_no_new_volume() {
    for unlookable in [false, true] {
        let rig = Rig::new();
        let spec = rig.spec(1);
        let directory = rig.config.directory_of(spec.id);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(&spec.write.data), b"").unwrap();
        let mark = directory.join(FLUSH_FAILED_FILE);
        if unlookable {
            lock(&UNLOOKABLE).push(directory.clone());
        } else {
            std::fs::write(&mark, b"").unwrap();
        }
        let (supervisor, _) = rig.opened().await;
        let why = if unlookable {
            "no record, and the mark of a failed flush could not be looked up"
        } else {
            "a mark of a failed flush and no record: \
             look at the directory, then remove flush-failed in it"
        };
        let left = vec![Left {
            name: spec.id.to_string(),
            why: why.to_owned(),
        }];
        let expected = StartReport {
            left,
            ..report(&[], &[], 1)
        };
        assert_eq!(started(&supervisor).await, expected, "{unlookable}");
        if unlookable {
            continue;
        }
        rig.calls();
        let served = supervisor.serve(spec.clone()).await;
        let refused = matches!(
            &served,
            Err(Error::Record {
                source: RecordError::MarkWithoutRecord,
                ..
            })
        );
        assert!(refused, "{served:?}");
        assert!(mark.exists());
        assert_eq!(rig.record(spec.id), None);
        assert!(!rig.calls().iter().any(|call| call.starts_with("start")));
        // The operator's step, and the same call goes on.
        std::fs::remove_file(&mark).unwrap();
        supervisor.serve(spec.clone()).await.unwrap();
        assert_eq!(rig.record(spec.id).unwrap().phase, Phase::Serving);
    }
}

/// Marks the record of `volume`, as a forget of a deleted volume leaves it
/// when it stops right after the mark.
fn mark(rig: &Rig, volume: Uuid) {
    let dir = RecordDir::open(&rig.config.directory_of(volume)).unwrap();
    let record = dir.read_of_any_boot().unwrap().unwrap();
    dir.mark_deleted(&record.identity()).unwrap();
}

/// A stopped volume of `boot` with a layer that has no key, a file that its
/// record does not name and a directory with a file.
fn full(rig: &Rig, boot: &str) -> VolumeSpec {
    let mut spec = rig.spec(1);
    sealed(rig, &mut spec);
    let directory = rig.config.directory_of(spec.id);
    std::fs::create_dir(directory.join("more")).unwrap();
    std::fs::write(directory.join("more/part"), b"part").unwrap();
    std::fs::write(directory.join("layer.old"), b"old").unwrap();
    record_of(rig, &spec, boot, Phase::Stopping);
    spec
}

/// Fails the first removal and no other.
fn stops_once(supervisor: &Supervisor) {
    let done = AtomicUsize::new(0);
    before_removal(supervisor, move || {
        if done.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(io::Error::other("a made-up failure"))
        } else {
            Ok(())
        }
    });
}

#[tokio::test]
async fn a_forget_of_a_deleted_volume_removes_its_tree_and_the_record_last() {
    let rig = Rig::new();
    let spec = full(&rig, BOOT);
    let directory = rig.config.directory_of(spec.id);
    let (supervisor, _) = rig.start().await;
    // What the directory holds before each removal, and whether its record
    // says deleted.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (at, into) = (directory.clone(), Arc::clone(&seen));
    before_removal(&supervisor, move || {
        let names = std::fs::read_dir(&at)?.map(|entry| Ok(entry?.file_name()));
        let names = names.collect::<io::Result<Vec<_>>>()?;
        let record = RecordDir::open(&at).and_then(|dir| dir.read_of_any_boot());
        let marked = record
            .map_err(io::Error::other)?
            .map(|record| record.deleted);
        lock(&into).push((names, marked));
        Ok(())
    });
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted);
    forgotten.await.unwrap();
    assert!(!directory.exists());
    let seen = lock(&seen);
    assert!(seen.len() > 3, "{seen:?}");
    for (names, marked) in seen.iter() {
        let data = names.iter().any(|n| n != RECORD_FILE && n != LOCK_FILE);
        assert!(!data || *marked == Some(true), "{seen:?}");
    }
}

#[tokio::test]
async fn a_deletion_that_stopped_after_its_mark_is_finished_by_the_start_of_either_boot() {
    for boot in [BOOT, EARLIER] {
        let rig = Rig::new();
        let spec = full(&rig, boot);
        mark(&rig, spec.id);
        let (supervisor, _) = rig.opened().await;
        let expected = report(&[spec.id], &[], 0);
        assert_eq!(supervisor.start().await.unwrap(), expected, "{boot}");
        assert!(!rig.config.directory_of(spec.id).exists(), "{boot}");
        // Its device ID is free again.
        let served = supervisor.serve(rig.spec(2)).await.unwrap();
        assert_eq!(served, device(7), "{boot}");
    }
}

#[tokio::test]
async fn a_forget_that_stops_leaves_a_marked_record_and_the_next_call_finishes() {
    for mode in [ForgetMode::VolumeDeleted, ForgetMode::VolumeKept] {
        let rig = Rig::new();
        let spec = full(&rig, BOOT);
        let directory = rig.config.directory_of(spec.id);
        let (supervisor, _) = rig.start().await;
        stops_once(&supervisor);
        let stopped = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
        assert!(matches!(stopped, Err(Error::Removal { .. })), "{stopped:?}");
        assert!(rig.record(spec.id).unwrap().deleted);
        assert!(directory.join("layer.old").exists());
        supervisor.forget(spec.id, mode).await.unwrap();
        assert!(!directory.exists(), "{mode:?}");
    }
}

#[tokio::test]
async fn a_volume_with_a_marked_record_is_not_served_and_gives_no_layer() {
    let rig = Rig::new();
    let spec = full(&rig, BOOT);
    let (supervisor, _) = rig.start().await;
    mark(&rig, spec.id);
    let before = under(rig.config.directory_of(spec.id));
    let mut later = spec.clone();
    later.bind_counter += 1;
    for asked in [spec.clone(), later] {
        let served = supervisor.serve(asked).await;
        let refused = matches!(
            served,
            Err(Error::Refused {
                why: Why::Deleted,
                ..
            })
        );
        assert!(refused, "{served:?}");
    }
    assert_eq!(supervisor.local_layers(spec.id).await.unwrap(), []);
    assert_eq!(under(rig.config.directory_of(spec.id)), before);
}

#[tokio::test]
async fn a_forget_removes_the_deleted_volume_of_another_boot() {
    for marked in [false, true] {
        let rig = Rig::new();
        let spec = full(&rig, EARLIER);
        if marked {
            mark(&rig, spec.id);
        }
        // Before the start, which would finish a marked one itself.
        let (supervisor, _) = rig.opened().await;
        let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted);
        forgotten.await.unwrap();
        assert!(!rig.config.directory_of(spec.id).exists(), "{marked}");
    }
}

#[tokio::test]
async fn a_forget_of_a_kept_volume_keeps_the_record_while_a_file_stands() {
    let data = Rig::bare(1).write.data;
    for name in [data.as_str(), "layer.old", "more/part", "more"] {
        let rig = Rig::new();
        let spec = rig.spec(1);
        let directory = rig.config.directory_of(spec.id);
        std::fs::remove_file(directory.join(&data)).unwrap();
        let path = directory.join(name);
        if name == "more" {
            std::fs::create_dir(&path).unwrap();
        } else {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, b"bytes").unwrap();
        }
        record_of(&rig, &spec, BOOT, Phase::Stopping);
        let (supervisor, _) = rig.start().await;
        let before = under(directory.clone());
        rig.calls();
        let kept = supervisor.forget(spec.id, ForgetMode::VolumeKept).await;
        assert!(files_stand(&kept), "{name}: {kept:?}");
        // Refused before anything: the host and the device are not asked.
        assert!(rig.calls().is_empty(), "{name}");
        assert_eq!(under(directory.clone()), before, "{name}");
        // With only the record and its lock file left, the record goes.
        let top = directory.join(name.split('/').next().unwrap());
        if top.is_dir() {
            std::fs::remove_dir_all(top).unwrap();
        } else {
            std::fs::remove_file(top).unwrap();
        }
        supervisor
            .forget(spec.id, ForgetMode::VolumeKept)
            .await
            .unwrap();
        assert_eq!(rig.record(spec.id), None, "{name}");
    }
}

#[tokio::test]
async fn a_file_that_comes_while_the_device_ends_keeps_the_record() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    std::fs::remove_file(&data).unwrap();
    record_of(&rig, &spec, BOOT, Phase::Stopping);
    let (supervisor, _) = rig.start().await;
    let told = Arc::new(Notify::new());
    *lock(&supervisor.inner.stop_at) = Some((Step::ForgetDeviceEnded, Arc::clone(&told)));
    let (one, volume) = (supervisor.clone(), spec.id);
    let call = tokio::spawn(async move { one.forget(volume, ForgetMode::VolumeKept).await });
    told.notified().await;
    std::fs::write(&data, b"bytes").unwrap();
    *lock(&supervisor.inner.stop_at) = None;
    supervisor.inner.go.notify_one();
    let kept = call.await.unwrap();
    assert!(files_stand(&kept), "{kept:?}");
    assert!(rig.record(volume).is_some());
}

fn files_stand(result: &Result<DeviceEnd, Error>) -> bool {
    matches!(
        result,
        Err(Error::Refused {
            why: Why::FilesStand,
            ..
        })
    )
}

#[tokio::test]
async fn a_forget_removes_no_file_of_a_deleted_volume_before_its_mark_is_synced() {
    let rig = Rig::new();
    let spec = full(&rig, BOOT);
    let (supervisor, _) = rig.start().await;
    mark(&rig, spec.id);
    let before = under(rig.config.directory_of(spec.id));
    supervisor
        .inner
        .fail_tree_sync
        .store(true, Ordering::SeqCst);
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(
        matches!(forgotten, Err(Error::Removal { .. })),
        "{forgotten:?}"
    );
    assert_eq!(under(rig.config.directory_of(spec.id)), before);
}

#[tokio::test]
async fn the_start_removes_no_file_of_a_deleted_volume_before_its_mark_is_synced() {
    let rig = Rig::new();
    let spec = full(&rig, BOOT);
    mark(&rig, spec.id);
    let (supervisor, _) = rig.opened().await;
    supervisor
        .inner
        .fail_tree_sync
        .store(true, Ordering::SeqCst);
    let before = under(rig.config.directory_of(spec.id));
    let report = supervisor.start().await.unwrap();
    assert!(report.removed.is_empty(), "{report:?}");
    assert_eq!(report.kept.len(), 1, "{report:?}");
    assert_eq!(under(rig.config.directory_of(spec.id)), before);
}

#[tokio::test]
async fn a_deletion_writes_no_failed_flush_and_goes_on_at_the_first_call() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    mark_of_flush(&rig, spec.id);
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted);
    forgotten.await.unwrap();
    assert!(!rig.config.directory_of(spec.id).exists());
}

fn mark_of_flush(rig: &Rig, volume: Uuid) {
    let mark = rig.config.directory_of(volume).join(FLUSH_FAILED_FILE);
    std::fs::write(mark, b"").unwrap();
}

#[tokio::test]
async fn a_deleted_volume_that_is_not_yet_removed_is_not_listed() {
    let rig = Rig::new();
    let spec = full(&rig, BOOT);
    let (supervisor, _) = rig.start().await;
    mark(&rig, spec.id);
    assert_eq!(supervisor.volumes().await.unwrap().volumes, []);
}

/// A stopped volume with a failed flush that was deleted, and whose removal
/// stopped.
async fn deleted_and_left(rig: &Rig) -> Supervisor {
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    mark_of_flush(rig, spec.id);
    stops_once(&supervisor);
    let stopped = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(matches!(stopped, Err(Error::Removal { .. })), "{stopped:?}");
    supervisor
}

#[tokio::test]
async fn a_close_does_not_name_a_deleted_volume_with_a_failed_flush() {
    let rig = Rig::new();
    let supervisor = deleted_and_left(&rig).await;
    let closed = supervisor.close().await;
    assert!(closed.is_ok(), "{closed:?}");
}

#[tokio::test]
async fn a_forget_of_a_deleted_volume_with_no_record_takes_only_an_empty_directory() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    // A forget of the kept volume leaves the lock file and the directory.
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    let kept = rig.kept(spec.id);
    supervisor.forget(spec.id, kept).await.unwrap();
    let directory = rig.config.directory_of(spec.id);
    assert!(directory.exists());
    let other = directory.join("layer.old");
    std::fs::write(&other, b"bytes").unwrap();
    // A pending record is removed only when it is a plain file.
    let pending = directory.join(PENDING_FILE);
    for made in ["layer.old", "a folder", "a link"] {
        match made {
            "a folder" => std::fs::create_dir(&pending).unwrap(),
            "a link" => std::os::unix::fs::symlink("nowhere", &pending).unwrap(),
            _ => {}
        }
        let before = std::fs::read_dir(&directory).unwrap().count();
        let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
        assert!(
            matches!(forgotten, Err(Error::NoRecord { .. })),
            "{made}: {forgotten:?}"
        );
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), before);
        match made {
            "a folder" => std::fs::remove_dir(&pending).unwrap(),
            "a link" => std::fs::remove_file(&pending).unwrap(),
            _ => std::fs::remove_file(&other).unwrap(),
        }
    }
    // The mark of a failed flush with no record stays, and the call names it.
    std::fs::write(directory.join(FLUSH_FAILED_FILE), b"").unwrap();
    std::fs::write(&pending, b"{").unwrap();
    let before = under(directory.clone());
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(
        matches!(
            forgotten,
            Err(Error::Record {
                source: RecordError::MarkWithoutRecord,
                ..
            })
        ),
        "{forgotten:?}"
    );
    assert_eq!(under(directory.clone()), before);
    std::fs::remove_file(directory.join(FLUSH_FAILED_FILE)).unwrap();
    std::fs::remove_file(&pending).unwrap();
    // The second call finds no directory.
    for _ in 0..2 {
        let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted);
        forgotten.await.unwrap();
        assert!(!directory.exists());
    }
}

#[tokio::test]
async fn a_forget_of_a_deleted_volume_ends_after_a_kill_in_its_first_record_write() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    // What a kill between the write of the pending record and its rename
    // leaves.
    let directory = rig.config.directory_of(spec.id);
    std::fs::remove_file(directory.join(&spec.write.data)).unwrap();
    std::fs::write(directory.join(LOCK_FILE), b"").unwrap();
    std::fs::write(directory.join(PENDING_FILE), b"{\"format\"").unwrap();
    // The start counts it, and a kept forget removes nothing.
    let (other, _) = rig.opened().await;
    assert_eq!(other.start().await.unwrap(), report(&[], &[], 1));
    let before = under(directory.clone());
    let kept = other.forget(spec.id, ForgetMode::VolumeKept).await;
    assert!(matches!(kept, Ok(DeviceEnd::NotThere)), "{kept:?}");
    assert_eq!(under(directory.clone()), before);
    // No removal leaves a pending record with no lock file, and one that
    // stops after the pending record is gone is ended by the next call.
    let at = directory.clone();
    let removals = AtomicUsize::new(0);
    before_removal(&other, move || {
        let pending = at.join(PENDING_FILE).exists();
        assert!(!pending || at.join(LOCK_FILE).exists());
        match removals.fetch_add(1, SeqCst) {
            1 => Err(io::Error::other("a test cut the removal")),
            _ => Ok(()),
        }
    });
    let cut = other.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(matches!(cut, Err(Error::Removal { .. })), "{cut:?}");
    assert!(!directory.join(PENDING_FILE).exists());
    for _ in 0..2 {
        let forgotten = other.forget(spec.id, ForgetMode::VolumeDeleted).await;
        assert!(
            matches!(forgotten, Ok(DeviceEnd::NotThere)),
            "{forgotten:?}"
        );
        assert!(!directory.exists());
    }
}

#[tokio::test]
async fn a_delete_cut_after_a_renamed_mark_is_finished_by_a_forget_and_by_a_start() {
    for by_start in [false, true] {
        let rig = Rig::new();
        let spec = full(&rig, BOOT);
        let directory = rig.config.directory_of(spec.id);
        std::fs::rename(
            directory.join(RECORD_FILE),
            directory.join(RECORD_DELETED_FILE),
        )
        .unwrap();
        let (supervisor, _) = rig.opened().await;
        // Cut at the last removal of a file, the record's.
        let at = directory.clone();
        before_removal(&supervisor, move || {
            let names = std::fs::read_dir(&at)?.count();
            match names {
                2 if at.join(RECORD_DELETED_FILE).exists() => {
                    Err(io::Error::other("a test cut the removal"))
                }
                _ => Ok(()),
            }
        });
        let cut = supervisor.forget(spec.id, ForgetMode::VolumeKept).await;
        assert!(matches!(cut, Err(Error::Removal { .. })), "{cut:?}");
        assert!(directory.join(RECORD_DELETED_FILE).exists());
        if by_start {
            let (other, _) = rig.opened().await;
            let started = other.start().await.unwrap();
            assert_eq!(started, report(&[spec.id], &[], 0));
        } else {
            before_removal(&supervisor, || Ok(()));
            let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeKept).await;
            forgotten.unwrap();
        }
        assert!(!directory.exists(), "by start: {by_start}");
    }
}

#[tokio::test]
async fn a_record_that_a_full_disk_marked_is_removed_last() {
    // Looked at directly: the removal below depends on the order of a read.
    let top = tempfile::tempdir().unwrap();
    for name in [RECORD_FILE, RECORD_DELETED_FILE, LOCK_FILE, "data"] {
        std::fs::write(top.path().join(name), b"").unwrap();
    }
    let listed = super::data_entries(&std::fs::File::open(top.path()).unwrap()).unwrap();
    assert_eq!(listed, ["data"]);
    let rig = Rig::new();
    let spec = full(&rig, BOOT);
    let directory = rig.config.directory_of(spec.id);
    mark(&rig, spec.id);
    std::fs::rename(
        directory.join(RECORD_FILE),
        directory.join(RECORD_DELETED_FILE),
    )
    .unwrap();
    let (supervisor, _) = rig.opened().await;
    let at = directory.clone();
    // The record says deleted before each removal that leaves a file.
    before_removal(&supervisor, move || {
        let names = std::fs::read_dir(&at)?.map(|entry| Ok(entry?.file_name()));
        let names = names.collect::<io::Result<Vec<_>>>()?;
        let data = names
            .iter()
            .any(|n| n != RECORD_DELETED_FILE && n != LOCK_FILE);
        let record = RecordDir::open(&at).and_then(|dir| dir.read_of_any_boot());
        let marked = record.map_err(io::Error::other)?.is_some_and(|r| r.deleted);
        match data && !marked {
            true => Err(io::Error::other("a file stands and no record says deleted")),
            false => Ok(()),
        }
    });
    let expected = report(&[spec.id], &[], 0);
    assert_eq!(supervisor.start().await.unwrap(), expected);
    assert!(!directory.exists());
}

#[tokio::test]
async fn a_kept_volume_whose_write_file_stands_after_its_stop_keeps_its_record() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let spec = rig.spec(1);
    supervisor.serve(spec.clone()).await.unwrap();
    let _ = supervisor
        .stop(spec.id, StopMode::Clean)
        .await
        .unwrap()
        .seen();
    let mode = rig.kept(spec.id);
    let data = rig.config.directory_of(spec.id).join(&spec.write.data);
    std::fs::write(&data, b"made-up guest bytes").unwrap();
    let kept = supervisor.forget(spec.id, mode).await;
    assert!(files_stand(&kept), "{kept:?}");
    assert!(rig.record(spec.id).is_some());
    assert_eq!(std::fs::read(&data).unwrap(), b"made-up guest bytes");
}

/// Takes the lock of a volume's directory, as another holder has it: a lock
/// belongs to the one open of the file, so it keeps out every other, in this
/// process as in another. No process is started for it, because a new one
/// holds, for a moment, a copy of every open file of the other tests.
fn held_lock(directory: &Path) -> std::fs::File {
    let file = std::fs::File::open(directory.join(LOCK_FILE)).unwrap();
    // Waited for: a process another test starts may hold the last lock's copy.
    file.lock().unwrap();
    file
}

/// Lays down what a kill inside the first write of a record leaves.
fn cut_in_first_write(rig: &Rig) -> (VolumeSpec, PathBuf) {
    let spec = rig.spec(1);
    let directory = rig.config.directory_of(spec.id);
    std::fs::remove_file(directory.join(&spec.write.data)).unwrap();
    std::fs::write(directory.join(LOCK_FILE), b"").unwrap();
    std::fs::write(directory.join(PENDING_FILE), b"{").unwrap();
    (spec, directory)
}

#[tokio::test]
async fn a_forget_answers_while_another_holder_keeps_the_lock_and_removes_nothing() {
    for with_record in [false, true] {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let (spec, directory) = if with_record {
            let spec = rig.spec(1);
            supervisor.serve(spec.clone()).await.unwrap();
            let _ = supervisor
                .stop(spec.id, StopMode::Clean)
                .await
                .unwrap()
                .seen();
            let directory = rig.config.directory_of(spec.id);
            (spec, directory)
        } else {
            cut_in_first_write(&rig)
        };
        let before = under(directory.clone());
        let holder = held_lock(&directory);
        let forget = supervisor.forget(spec.id, ForgetMode::VolumeDeleted);
        // A forget that waits with no limit fails here, and does not hang.
        let answer = tokio::time::timeout(Duration::from_secs(20), forget).await;
        let refused = answer.unwrap();
        assert!(
            matches!(
                refused,
                Err(Error::Record {
                    source: RecordError::Busy,
                    ..
                })
            ),
            "{with_record}: {refused:?}"
        );
        assert_eq!(under(directory.clone()), before, "{with_record}");
        drop(holder);
        let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
        forgotten.unwrap();
        assert!(!directory.exists(), "{with_record}");
    }
}

#[tokio::test]
async fn a_forget_keeps_the_lock_file_until_the_pending_record_is_gone_on_disk() {
    let rig = Rig::new();
    let (supervisor, _) = rig.start().await;
    let (spec, directory) = cut_in_first_write(&rig);
    supervisor.inner.fail_tree_sync.store(true, SeqCst);
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(
        matches!(forgotten, Err(Error::Removal { .. })),
        "{forgotten:?}"
    );
    assert!(directory.join(LOCK_FILE).exists());
    supervisor.inner.fail_tree_sync.store(false, SeqCst);
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    forgotten.unwrap();
    assert!(!directory.exists());
}

// No call of this supervisor takes a record of another boot away while the
// start runs: serve answers NotStarted, and the other calls refuse the record.
// The test removes the record file itself, as a hand from outside would, while
// the start waits for the host between its two looks at the record.
#[tokio::test]
async fn a_tree_whose_record_is_gone_at_the_second_look_is_kept() {
    let rig = Rig::new();
    let mut spec = rig.spec(1);
    sealed(&rig, &mut spec);
    record_of(&rig, &spec, EARLIER, Phase::Serving);
    let directory = rig.config.directory_of(spec.id);
    let (supervisor, _) = rig.opened().await;
    rig.host.hold_state.store(true, SeqCst);
    let starting = {
        let supervisor = supervisor.clone();
        tokio::spawn(async move { supervisor.start().await })
    };
    until(|| lock(&rig.log).iter().any(|call| call == "state")).await;
    std::fs::remove_file(directory.join(RECORD_FILE)).unwrap();
    let before = under(directory.clone());
    rig.host.hold_state.store(false, SeqCst);
    rig.host.release.notify_one();
    let mut done = starting.await.unwrap().unwrap();
    for kept in &mut done.kept {
        assert!(kept.bytes.take().is_some(), "{kept:?}");
    }
    assert!(
        directory.join("layer.sealed").exists(),
        "the start removed a layer with no key whose record is gone"
    );
    assert_eq!(done, report(&[], &[(spec.id, KeptReason::RecordGone)], 0));
    assert_eq!(under(directory), before);
}

#[tokio::test]
async fn a_tree_that_cannot_be_looked_into_says_that_nothing_was_removed() {
    let rig = Rig::new();
    let spec = stale(&rig, 1);
    // Deeper than a walk goes, which stops root too.
    let mut closed = rig.config.directory_of(spec.id);
    closed.extend(std::iter::repeat_n("d", super::MAX_DEPTH + 2));
    std::fs::create_dir_all(&closed).unwrap();
    let (supervisor, _) = rig.opened().await;
    let report = supervisor.start().await.unwrap();
    let kept = &report.kept[0];
    assert!(
        matches!(kept.reason, KeptReason::NotLooked { .. }),
        "{kept:?}"
    );
    let said = kept.reason.to_string();
    assert!(said.starts_with("nothing was removed"), "{said}");
    assert_eq!(kept.bytes, None);
    assert!(
        rig.config
            .directory_of(spec.id)
            .join(&spec.write.data)
            .exists()
    );
}

#[test]
fn a_count_of_space_that_is_over_its_time_has_no_size() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("one"), b"one").unwrap();
    let late = super::bytes_of(temp.path(), std::time::Instant::now());
    assert_eq!(late.unwrap_err().kind(), io::ErrorKind::TimedOut);
    let later = std::time::Instant::now() + Duration::from_secs(10);
    super::bytes_of(temp.path(), later).unwrap();
}

/// A walk holds one handle for each level, so it goes only so far down.
#[tokio::test]
async fn a_tree_that_is_too_deep_to_walk_is_kept_with_no_size() {
    for (deep, is_kept) in [(super::MAX_DEPTH, false), (super::MAX_DEPTH + 1, true)] {
        let rig = Rig::new();
        let spec = stale(&rig, 1);
        let mut path = rig.config.directory_of(spec.id);
        path.extend(std::iter::repeat_n("d", deep));
        std::fs::create_dir_all(path).unwrap();
        let (supervisor, _) = rig.opened().await;
        let report = supervisor.start().await.unwrap();
        if is_kept {
            let kept = &report.kept[0];
            assert!(
                matches!(kept.reason, KeptReason::NotLooked { .. }),
                "{kept:?}"
            );
            assert_eq!(kept.bytes, None);
        } else {
            assert_eq!(report.removed, [spec.id]);
        }
    }
}

#[tokio::test]
async fn a_record_of_another_format_is_kept_by_the_start_and_by_every_call() {
    // Each of another boot, so that a record that could be read would go.
    let older = concat!(
        r#"{"version":1,"boot_id":"boot-z","volume_id":"@","holder":"holder-a","#,
        r#""bind_counter":7,"list_version":3,"node_counter":5,"layers":[],"write":"#,
        r#"{"id":"00000000-0000-0000-0000-0000000003e8","parent":null,"#,
        r#""data":"write.data","index":"write.index"},"#,
        r#""device_id":9,"owner_tag":11,"phase":"stopping","recoveries":[]}"#,
    );
    let newer = older.replace("\"version\":1", "\"version\":3");
    for text in [older.to_owned(), newer] {
        for name in [RECORD_FILE, RECORD_DELETED_FILE] {
            let rig = Rig::new();
            let spec = rig.spec(1);
            let directory = rig.config.directory_of(spec.id);
            let text = text.replace('@', &spec.id.to_string());
            std::fs::write(directory.join(name), text).unwrap();
            std::fs::write(directory.join(LOCK_FILE), b"").unwrap();
            let before = under(rig.config.volumes_root.clone());

            let (supervisor, _) = rig.opened().await;
            let started = supervisor.start().await.unwrap();
            let left: Vec<_> = started.left.iter().map(|left| &left.name).collect();
            assert_eq!(left, [&spec.id.to_string()]);
            assert!(
                started.left[0].why.contains("format version"),
                "{started:?}"
            );
            assert!(started.removed.is_empty(), "{started:?}");

            let (volume, limit) = (spec.id, Duration::from_secs(5));
            let next = NewWrite {
                id: Uuid::from_u128(2000),
                data: "data-2000".to_owned(),
                index: "index-2000".to_owned(),
            };
            let refused = [
                ("serve", supervisor.serve(spec.clone()).await.err()),
                (
                    "serve_again",
                    supervisor.serve_again(spec.clone()).await.err(),
                ),
                ("stop", supervisor.stop(volume, StopMode::Clean).await.err()),
                (
                    "forced stop",
                    supervisor.stop(volume, StopMode::Forced).await.err(),
                ),
                ("rest", supervisor.rest(volume, limit).await.err()),
                (
                    "rest_and_count",
                    supervisor.rest_and_count(volume, limit).await.err(),
                ),
                (
                    "switch",
                    supervisor.switch_write_file(volume, next).await.err(),
                ),
                (
                    "set_layer_key",
                    supervisor
                        .set_layer_key(volume, "holder-a", 7, Uuid::from_u128(1), "key")
                        .await
                        .err(),
                ),
                (
                    "remove_write_file",
                    supervisor
                        .remove_write_file(volume, "holder-a", 7)
                        .await
                        .err(),
                ),
                (
                    "forget as kept",
                    supervisor
                        .forget(volume, ForgetMode::VolumeKept)
                        .await
                        .err(),
                ),
                (
                    "forget as deleted",
                    supervisor
                        .forget(volume, ForgetMode::VolumeDeleted)
                        .await
                        .err(),
                ),
            ];
            for (call, error) in refused {
                let error = format!("{error:?}");
                assert!(error.contains("UnsupportedVersion"), "{call}: {error}");
            }
            supervisor.close().await.unwrap();
            assert_eq!(under(rig.config.volumes_root.clone()), before);
        }
    }
}

/// A delete ends from every state a record can be in, before and after a
/// reboot. A failed flush, said by the record or by its mark alone, changes
/// that for no other verb.
#[tokio::test]
async fn a_delete_ends_from_every_state_of_a_record() {
    use FailReason::{FlushFailed, NotOurs, SealFailed, TriesUsedUp};
    // The phase, whether it is at rest, and whether the mark is there.
    let rows = [
        (Phase::Starting, false, false),
        (Phase::Serving, false, false),
        (Phase::Stopping, false, false),
        (Phase::Stopping, true, false),
        (Phase::Failed(TriesUsedUp), false, false),
        (Phase::Failed(NotOurs), false, false),
        (Phase::Failed(SealFailed), false, false),
        (Phase::Failed(FlushFailed), false, false),
        (Phase::Failed(FlushFailed), false, true),
        (Phase::Starting, false, true),
        (Phase::Serving, false, true),
        (Phase::Stopping, false, true),
    ];
    // The boot of the record, whether the start ran before the delete, and
    // whether another's device has the record's number.
    let boots = [(BOOT, true), (EARLIER, false), (EARLIER, true)];
    let cases = boots.map(|boot| [(boot, false), (boot, true)]);
    for ((boot, started), other) in cases.into_iter().flatten() {
        for (phase, at_rest, marked) in rows {
            let row = format!("{boot} {started} {other} {phase:?} {at_rest} {marked}");
            let rig = Rig::new();
            let spec = stale(&rig, 1);
            let directory = rig.config.directory_of(spec.id);
            edit(&rig, &spec, |record| {
                record.boot_id = boot.to_owned();
                record.phase = phase;
                record.at_rest = at_rest;
            });
            if marked {
                std::fs::write(directory.join(FLUSH_FAILED_FILE), b"").unwrap();
            }
            if other {
                *lock(&rig.devices.tag) = Some(1);
            }
            let supervisor = if started {
                rig.start().await.0
            } else {
                rig.opened().await.0
            };
            let failed = marked || phase == Phase::Failed(FlushFailed);
            if boot == EARLIER && failed {
                let kept = supervisor.forget(spec.id, rig.kept(spec.id)).await;
                let kept = kept.map_err(|error| error.to_string());
                assert!(kept.is_err(), "{row}: {kept:?}");
                assert!(supervisor.serve(spec.clone()).await.is_err(), "{row}");
                assert!(directory.join(RECORD_FILE).exists(), "{row}");
            }
            let mut deleted = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
            // On its own boot, a record that starts or serves is stopped first.
            let unstopped = matches!(phase, Phase::Starting | Phase::Serving);
            if let Err(Error::Refused {
                why: Why::NotStopped,
                ..
            }) = &deleted
            {
                assert!(boot == BOOT && unstopped, "{row}: {deleted:?}");
                let stopped = supervisor.stop(spec.id, StopMode::Forced).await;
                assert!(stopped.is_ok(), "{row}: {stopped:?}");
                deleted = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
            }
            assert!(deleted.is_ok(), "{row}: {deleted:?}");
            let ended = lock(&rig.devices.ended).clone();
            assert!(!other || ended.is_empty(), "{row}: {ended:?}");
            assert!(!directory.exists(), "{row}");
            let again = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
            assert!(matches!(again, Ok(DeviceEnd::NotThere)), "{row}: {again:?}");
        }
    }
}

/// Volumes 1 and 2 are of an earlier boot, so the start lists both, and it
/// removes 1 first. A step of that removal puts `put` in the place of the
/// record of 2, which the start has not looked at yet: `Some(None)` is bytes
/// that cannot be read, `None` is no record. The tree of 2 stays as it was.
async fn record_changes_before_its_removal_looks(put: Option<Option<(Phase, bool)>>) {
    let rig = Rig::new();
    let first = stale(&rig, 1);
    let mut spec = rig.spec(2);
    stored(&rig, &mut spec);
    let directory = rig.config.directory_of(spec.id);
    let file = directory.join(RECORD_FILE);
    let bytes = put.map(|record| match record {
        Some((phase, at_rest)) => {
            record_of(&rig, &spec, BOOT, phase);
            edit(&rig, &spec, |record| record.at_rest = at_rest);
            let bytes = std::fs::read(&file).unwrap();
            std::fs::remove_file(&file).unwrap();
            bytes
        }
        None => b"not a record".to_vec(),
    });
    record_of(&rig, &spec, EARLIER, Phase::Serving);
    let files = || {
        let mut files = under(directory.clone());
        files.retain(|(path, _)| !path.ends_with(RECORD_FILE));
        files
    };
    let before = files();
    let (supervisor, _) = rig.opened().await;
    let changed = Arc::new(AtomicUsize::new(0));
    let (count, at, put) = (Arc::clone(&changed), file.clone(), bytes.clone());
    before_removal(&supervisor, move || {
        if count.fetch_add(1, SeqCst) == 0 {
            match &put {
                Some(bytes) => std::fs::write(&at, bytes)?,
                None => std::fs::remove_file(&at)?,
            }
        }
        Ok(())
    });

    let done = started(&supervisor).await;

    assert!(changed.load(SeqCst) > 0, "the record was not changed");
    assert!(directory.exists(), "the start removed the tree of volume 2");
    assert_eq!(files(), before);
    assert_eq!(std::fs::read(&file).ok(), bytes);
    let kept = [(spec.id, KeptReason::RecordChanged)];
    assert_eq!(done, report(&[first.id], &kept, 0));
}

#[tokio::test]
async fn a_tree_whose_record_serves_on_this_boot_when_its_removal_looks_is_kept() {
    record_changes_before_its_removal_looks(Some(Some((Phase::Serving, false)))).await;
}

#[tokio::test]
async fn a_tree_whose_record_starts_on_this_boot_when_its_removal_looks_is_kept() {
    record_changes_before_its_removal_looks(Some(Some((Phase::Starting, false)))).await;
}

#[tokio::test]
async fn a_tree_whose_record_is_at_rest_on_this_boot_when_its_removal_looks_is_kept() {
    record_changes_before_its_removal_looks(Some(Some((Phase::Stopping, true)))).await;
}

#[tokio::test]
async fn a_tree_whose_record_cannot_be_read_when_its_removal_looks_is_kept() {
    record_changes_before_its_removal_looks(Some(None)).await;
}

#[tokio::test]
async fn a_tree_with_no_record_when_its_removal_looks_is_kept() {
    record_changes_before_its_removal_looks(None).await;
}

// The host booted while the volume was being written.
#[tokio::test]
async fn a_tree_of_another_boot_whose_record_is_not_at_rest_is_left() {
    let rig = Rig::new();
    let spec = rig.spec(1);
    record_of(&rig, &spec, "boot-y", Phase::Serving);
    let directory = rig.config.directory_of(spec.id);
    let before = under(directory.clone());
    let (supervisor, _) = rig.opened().await;
    let done = supervisor.start().await.unwrap();
    assert_eq!(under(directory), before);
    let [kept] = done.kept.as_slice() else {
        panic!("{done:?}");
    };
    assert_eq!(
        (kept.volume, &kept.reason),
        (spec.id, &KeptReason::FlushNotKnown)
    );
    assert_eq!(
        (done.removed.len(), done.left.len(), done.no_record),
        (0, 0, 0)
    );
}

// A record of another boot that was restored into the wrong volume's
// directory.
#[tokio::test]
async fn a_tree_whose_record_names_another_volume_is_left() {
    let rig = Rig::new();
    let (spec, other) = (stale(&rig, 1), stale(&rig, 2));
    let directory = rig.config.directory_of(spec.id);
    let from = rig.config.directory_of(other.id).join(RECORD_FILE);
    std::fs::copy(from, directory.join(RECORD_FILE)).unwrap();
    let before = under(directory.clone());
    let (supervisor, _) = rig.opened().await;
    let (lines, _guard) = error_lines();
    let done = started(&supervisor).await;
    assert_eq!(under(directory), before);
    let said = |line: &&String| line.contains("names another volume");
    let lines = lock(&lines.0).clone();
    assert_eq!(lines.iter().filter(said).count(), 1, "{lines:?}");
    let kept = [(spec.id, KeptReason::OtherVolume)];
    assert_eq!(done, report(&[other.id], &kept, 0));
}

/// A mount needs a mount namespace of its own, which CI does not give:
/// `unshare -rm cargo test -p pplx-space-disk-supervisor mounted -- --ignored`
#[tokio::test]
#[ignore = "needs a mount namespace: run under unshare -rm"]
async fn a_tree_that_is_mounted_at_its_volume_directory_is_left() {
    let rig = Rig::new();
    let spec = stale(&rig, 1);
    let directory = rig.config.directory_of(spec.id);
    let elsewhere = tempfile::tempdir().unwrap();
    for entry in std::fs::read_dir(&directory).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), elsewhere.path().join(entry.file_name())).unwrap();
    }
    let mount = |program: &str, args: &[&std::ffi::OsStr]| {
        let done = std::process::Command::new(program).args(args).status();
        assert!(done.unwrap().success(), "{program} failed");
    };
    let from = elsewhere.path().as_os_str();
    mount("mount", &["--bind".as_ref(), from, directory.as_os_str()]);
    let before = under(elsewhere.path().to_path_buf());
    let (supervisor, _) = rig.opened().await;
    let mut done = supervisor.start().await.unwrap();
    let after = under(elsewhere.path().to_path_buf());
    mount("umount", &[directory.as_os_str()]);
    // The size hangs on what the mount covers.
    for kept in &mut done.kept {
        kept.bytes = None;
    }
    let detail = format!("{} is a mount point", spec.id);
    let kept = [(spec.id, KeptReason::NotLooked { detail })];
    assert_eq!(after, before);
    assert_eq!(done, report(&[], &kept, 0));
}

#[tokio::test]
async fn a_deleted_record_of_another_volume_takes_no_tree() {
    let rig = Rig::new();
    let (spec, other) = (stale(&rig, 1), stale(&rig, 2));
    let directory = rig.config.directory_of(spec.id);
    let theirs = rig.config.directory_of(other.id);
    let dir = RecordDir::open(&theirs).unwrap();
    let record = dir.read_of_any_boot().unwrap().unwrap();
    dir.mark_deleted(&record.identity()).unwrap();
    std::fs::copy(theirs.join(RECORD_FILE), directory.join(RECORD_FILE)).unwrap();
    let before = under(directory.clone());
    let (supervisor, _) = rig.opened().await;
    let done = started(&supervisor).await;
    assert_eq!(under(directory), before);
    assert_eq!(done.kept.len(), 1, "{done:?}");
    assert_eq!(done.kept[0].reason, KeptReason::OtherVolume);
    assert_eq!(done.removed, [other.id]);
}

/// A delete of a volume whose device does not end: the record says deleted
/// and every file is there.
async fn marked_and_not_ended(rig: &Rig) -> VolumeSpec {
    let spec = full(rig, BOOT);
    let (supervisor, _) = rig.start().await;
    rig.devices.fail_end.store(true, SeqCst);
    let failed = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(matches!(failed, Err(Error::Device { .. })), "{failed:?}");
    assert!(rig.record(spec.id).unwrap().deleted);
    assert!(rig.config.directory_of(spec.id).join("layer.old").exists());
    supervisor.close().await.unwrap();
    rig.calls();
    spec
}

fn ends(rig: &Rig) -> usize {
    let calls = rig.calls();
    calls.iter().filter(|call| call.starts_with("end ")).count()
}

#[tokio::test]
async fn a_delete_is_marked_before_the_device_ends_and_the_start_finishes_it() {
    let rig = Rig::new();
    let spec = marked_and_not_ended(&rig).await;
    let directory = rig.config.directory_of(spec.id);
    let before = under(directory.clone());
    // No file goes while the device does not end.
    let (first, _) = rig.opened().await;
    let done = started(&first).await;
    let [kept] = done.kept.as_slice() else {
        panic!("{done:?}");
    };
    assert!(
        matches!(kept.reason, KeptReason::DeviceNotEnded { .. }),
        "{done:?}"
    );
    assert_eq!(under(directory.clone()), before);
    first.close().await.unwrap();
    rig.devices.fail_end.store(false, SeqCst);
    rig.calls();
    let (next, _) = rig.opened().await;
    let done = started(&next).await;
    assert_eq!(done.removed, [spec.id]);
    assert_eq!(ends(&rig), 1);
    assert!(!directory.exists());
}

#[tokio::test]
async fn a_forget_of_a_marked_record_ends_the_device_before_the_tree_goes() {
    let rig = Rig::new();
    let spec = marked_and_not_ended(&rig).await;
    let directory = rig.config.directory_of(spec.id);
    let (supervisor, _) = rig.opened().await;
    let still = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    assert!(matches!(still, Err(Error::Device { .. })), "{still:?}");
    assert!(directory.join("layer.old").exists());
    rig.devices.fail_end.store(false, SeqCst);
    rig.calls();
    let forgotten = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
    forgotten.unwrap();
    assert_eq!(ends(&rig), 1);
    assert!(!directory.exists());
}

#[tokio::test]
#[ignore = "needs a mount namespace: run under unshare -rm"]
async fn a_tree_with_something_mounted_below_its_directory_is_left() {
    // A directory that holds only a symlink, and a file over a file that the
    // record names.
    for on_a_directory in [true, false] {
        let rig = Rig::new();
        let spec = stale(&rig, 1);
        let directory = rig.config.directory_of(spec.id);
        let elsewhere = tempfile::tempdir().unwrap();
        let (from, at) = if on_a_directory {
            std::os::unix::fs::symlink("nowhere", elsewhere.path().join("link")).unwrap();
            let at = directory.join("below");
            std::fs::create_dir(&at).unwrap();
            (elsewhere.path().to_path_buf(), at)
        } else {
            let from = elsewhere.path().join("other");
            std::fs::write(&from, b"other").unwrap();
            let at = directory.join("write.data");
            std::fs::write(&at, b"written").unwrap();
            (from, at)
        };
        let mount = |program: &str, args: &[&std::ffi::OsStr]| {
            let done = std::process::Command::new(program).args(args).status();
            assert!(done.unwrap().success(), "{program} failed");
        };
        mount(
            "mount",
            &["--bind".as_ref(), from.as_os_str(), at.as_os_str()],
        );
        let before = under(elsewhere.path().to_path_buf());
        let tree = under(directory.clone());
        let (supervisor, _) = rig.opened().await;
        let done = supervisor.start().await.unwrap();
        let after = under(elsewhere.path().to_path_buf());
        let left = under(directory.clone());
        mount("umount", &[at.as_os_str()]);
        assert_eq!(after, before);
        assert_eq!(left, tree);
        assert!(done.removed.is_empty(), "{done:?}");
        let kept: Vec<_> = done.kept.iter().map(|k| (k.volume, &k.reason)).collect();
        assert!(
            matches!(kept[..], [(volume, KeptReason::NotLooked { .. })] if volume == spec.id),
            "{done:?}"
        );
    }
}

#[tokio::test]
async fn a_marked_record_of_an_earlier_boot_goes_with_no_end_of_a_device() {
    let rig = Rig::new();
    let spec = stale(&rig, 1);
    let directory = rig.config.directory_of(spec.id);
    let dir = RecordDir::open(&directory).unwrap();
    let record = dir.read_of_any_boot().unwrap().unwrap();
    dir.mark_deleted(&record.identity()).unwrap();
    let (supervisor, _) = rig.opened().await;
    rig.calls();
    let done = started(&supervisor).await;
    assert_eq!(done.removed, [spec.id]);
    // A device of an earlier boot is gone, and its ID may be another's now.
    assert_eq!(ends(&rig), 0);
    assert!(!directory.exists());
}

#[tokio::test(start_paused = true)]
async fn an_end_that_never_answers_leaves_the_files_of_a_marked_record() {
    let rig = Rig::new();
    let spec = marked_and_not_ended(&rig).await;
    rig.devices.fail_end.store(false, SeqCst);
    rig.devices.hang_end.store(true, SeqCst);
    let directory = rig.config.directory_of(spec.id);
    let before = under(directory.clone());
    let (supervisor, _) = rig.opened().await;
    let done = started(&supervisor).await;
    let [kept] = done.kept.as_slice() else {
        panic!("{done:?}");
    };
    assert!(
        matches!(kept.reason, KeptReason::DeviceNotEnded { .. }),
        "{done:?}"
    );
    assert_eq!(under(directory), before);
}
