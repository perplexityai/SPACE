//! Tests of the removal that the start runs. Every value is made up.

use std::io;
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use pplx_space_disk_record::{
    FailReason, LOCK_FILE, Layer, LocalFile, PENDING_FILE, Phase, RECORD_FILE, Record, RecordDir,
    RecordError,
};
use uuid::Uuid;

use super::{Left, StartReport};
use crate::stand_in::{BOOT, How, Rig, device, lock};
use crate::{Error, Host as _, MgrSpec, Supervisor, VolumeSpec};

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
        layers: spec.layers.clone(),
        write: spec.write.clone(),
        device_id: 7,
        owner_tag: 55,
        // A record of the earlier boot was put to rest before that boot ended.
        phase: if boot == EARLIER {
            Phase::Stopping
        } else {
            phase
        },
        at_rest: boot == EARLIER,
        recoveries: Vec::new(),
    };
    let dir = RecordDir::open(&rig.config.directory_of(spec.id)).unwrap();
    dir.create(&record).unwrap();
}

/// A volume with its write file and a record of an earlier boot.
fn stale(rig: &Rig, number: u128) -> VolumeSpec {
    let spec = rig.spec(number);
    record_of(rig, &spec, EARLIER, Phase::Serving);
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
        local: Some(local),
    }];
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

fn report(removed: &[Uuid], left: &[(Uuid, &str)], no_record: usize) -> StartReport {
    let entry = |(volume, why): &(Uuid, &str)| Left {
        name: volume.to_string(),
        why: (*why).to_owned(),
    };
    StartReport {
        removed: removed.to_vec(),
        left: left.iter().map(entry).collect(),
        no_record,
    }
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
    sealed(&rig, &mut removed);
    removed.layers[0].key = Some("key-1".to_owned());
    record_of(&rig, &removed, EARLIER, Phase::Serving);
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
        sealed(&rig, &mut spec);
        spec.layers[0].key = Some("key-1".to_owned());
        record_of(&rig, &spec, EARLIER, Phase::Serving);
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
            // Four entries, the look that finds no more, the record, the
            // lock file and the directory.
            assert_eq!(allowed, 8);
            break;
        }
        assert_eq!(first.left.len(), 1, "after {allowed}");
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
        let second = next.start().await.unwrap();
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
        let why = why.replace("{}", &spec.id.to_string());
        let expected = report(&[], &[(spec.id, &why)], 0);
        assert_eq!(supervisor.start().await.unwrap(), expected);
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
    let why = "a layer in the record has no key";
    let expected = report(&[], &[(spec.id, why)], 0);
    assert_eq!(supervisor.start().await.unwrap(), expected);
    assert_eq!(under(rig.config.volumes_root.clone()), before);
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
        let why = "the tree holds a file that the record does not name";
        let expected = report(&[], &[(spec.id, why)], 0);
        assert_eq!(supervisor.start().await.unwrap(), expected, "{name}");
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
    let why = "the tree could not be removed: a made-up failure";
    let expected = report(&[second.id], &[(first.id, why)], 0);
    assert_eq!(supervisor.start().await.unwrap(), expected);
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
    let done = starting.await.unwrap().unwrap();
    assert!(
        directory.join("layer.sealed").exists(),
        "the start removed a layer with no key whose record is gone"
    );
    assert_eq!(done, report(&[], &[(spec.id, "the record is gone")], 0));
    assert_eq!(under(directory), before);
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
    let why = "the record is not at rest";
    assert_eq!(done, report(&[], &[(spec.id, why)], 0));
}

// A record that was restored into the wrong volume's directory.
#[tokio::test]
async fn a_tree_whose_record_names_another_volume_is_left() {
    let rig = Rig::new();
    let (spec, other) = (stale(&rig, 1), stale(&rig, 2));
    let directory = rig.config.directory_of(spec.id);
    let from = rig.config.directory_of(other.id).join(RECORD_FILE);
    std::fs::copy(from, directory.join(RECORD_FILE)).unwrap();
    let before = under(directory.clone());
    let (supervisor, _) = rig.opened().await;
    let done = supervisor.start().await.unwrap();
    assert_eq!(under(directory), before);
    let why = "the record names another volume";
    assert_eq!(done, report(&[other.id], &[(spec.id, why)], 0));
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
    let report_of_start = supervisor.start().await.unwrap();
    let after = under(elsewhere.path().to_path_buf());
    mount("umount", &[directory.as_os_str()]);
    let why = "the volume's directory is a mount point";
    assert_eq!(after, before);
    assert_eq!(report_of_start, report(&[], &[(spec.id, why)], 0));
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
        let report_of_start = supervisor.start().await.unwrap();
        let after = under(elsewhere.path().to_path_buf());
        let left = under(directory.clone());
        mount("umount", &[at.as_os_str()]);
        let why = "something is mounted in the volume's tree";
        assert_eq!(after, before);
        assert_eq!(left, tree);
        assert_eq!(report_of_start, report(&[], &[(spec.id, why)], 0));
    }
}
