//! The removal with real mounts. Each test runs again, by itself, in a child
//! of the test binary that has its own user and mount namespace, so it can bind
//! mount without privileges and leaves no mount behind. A host that allows no
//! such namespace fails them. In Bazel they are `:privileged_unit_test`.

use std::io::Write as _;
use std::path::Path;
use std::process::Command;
use std::sync::Once;

use super::*;
use crate::sweep::KeptReason;

const CHILD: &str = "SPACE_SWEEP_MOUNT_CHILD";
const RAN: &str = "ran with real mounts";

fn in_private_mounts(test: &str, body: impl Future<Output = ()>) {
    let test = format!("sweep::tests::mounts::{test}");
    if std::env::var_os(CHILD).is_some() {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.enable_all().build().unwrap().block_on(body);
        writeln!(std::io::stdout(), "{RAN}").unwrap();
        return;
    }
    let output = Command::new("unshare")
        .args(["-Urm", "--"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains(RAN),
        "{test}: {}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    writeln!(std::io::stderr(), "{test}: {RAN}").unwrap();
}

fn bind(source: &Path, target: &Path) {
    let status = Command::new("mount")
        .arg("--bind")
        .args([source, target])
        .status()
        .unwrap();
    assert!(status.success(), "mount --bind: {status}");
}

/// A stale volume with the empty directory `inside`, and beside all volumes a
/// directory with a file to mount from.
fn volume_and_source(rig: &Rig, inside: &str) -> (Uuid, PathBuf, PathBuf) {
    let volume = stale(rig, 1).id;
    let directory = rig.config.directory_of(volume);
    std::fs::create_dir_all(directory.join(inside)).unwrap();
    let source = rig.config.volumes_root.with_file_name("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(source.join("kept"), b"kept").unwrap();
    (volume, directory, source)
}

/// Makes the mount when the tree was looked through.
fn mount_after_the_look(supervisor: &Supervisor, source: PathBuf, target: PathBuf) {
    let once = Once::new();
    let hook = move || {
        once.call_once(|| bind(&source, &target));
        Ok(())
    };
    let slot = supervisor.inner.after_look.lock();
    *slot.unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(hook));
}

/// Starts, and sees that the tree of `volume` stays because of `mounted`,
/// with nothing of it removed.
async fn start_leaves(supervisor: &Supervisor, volume: Uuid, mounted: &str) {
    let detail = format!("{mounted} is a mount point");
    starts_with(supervisor, volume, KeptReason::NotLooked { detail }).await;
}

async fn starts_with(supervisor: &Supervisor, volume: Uuid, reason: KeptReason) {
    let mut report = supervisor.start().await.unwrap();
    // The size hangs on what the mount covers.
    for kept in &mut report.kept {
        kept.bytes = None;
    }
    assert_eq!(report, super::report(&[], &[(volume, reason)], 0));
}

#[test]
fn a_mount_on_a_volume_directory_keeps_the_whole_tree() {
    in_private_mounts(
        "a_mount_on_a_volume_directory_keeps_the_whole_tree",
        async {
            let rig = Rig::new();
            let (volume, directory, _) = volume_and_source(&rig, "more");
            bind(&directory, &directory);
            let before = under(directory.clone());
            let (supervisor, _) = rig.opened().await;
            start_leaves(&supervisor, volume, &volume.to_string()).await;
            assert_eq!(under(directory), before);
        },
    );
}

#[test]
fn a_mount_inside_a_tree_keeps_the_whole_tree() {
    in_private_mounts("a_mount_inside_a_tree_keeps_the_whole_tree", async {
        let rig = Rig::new();
        let (volume, directory, source) = volume_and_source(&rig, "more/inside");
        bind(&source, &directory.join("more/inside"));
        let before = (under(directory.clone()), under(source.clone()));
        let (supervisor, _) = rig.opened().await;
        start_leaves(&supervisor, volume, &format!("{volume}/more/inside")).await;
        assert_eq!((under(directory), under(source)), before);
    });
}

#[test]
fn a_volume_directory_mounted_after_the_look_is_not_entered() {
    in_private_mounts(
        "a_volume_directory_mounted_after_the_look_is_not_entered",
        async {
            let rig = Rig::new();
            let (volume, directory, _) = volume_and_source(&rig, "more");
            let before = under(directory.clone());
            let (supervisor, _) = rig.opened().await;
            mount_after_the_look(&supervisor, directory.clone(), directory.clone());
            start_leaves(&supervisor, volume, &volume.to_string()).await;
            assert_eq!(under(directory), before);
        },
    );
}

#[test]
fn a_mount_that_the_keep_walk_meets_is_not_entered() {
    in_private_mounts("a_mount_that_the_keep_walk_meets_is_not_entered", async {
        let rig = Rig::new();
        let (volume, directory, source) = volume_and_source(&rig, "inside");
        let before = under(source.clone());
        let (supervisor, _) = rig.opened().await;
        mount_after_the_look(&supervisor, source.clone(), directory.join("inside"));
        start_leaves(&supervisor, volume, "inside").await;
        assert_eq!(under(source), before);
        assert!(directory.join(RECORD_FILE).exists());
        assert!(directory.join(Rig::bare(1).write.data).exists());
    });
}

#[test]
fn a_directory_mounted_inside_during_the_removal_is_not_entered() {
    in_private_mounts(
        "a_directory_mounted_inside_during_the_removal_is_not_entered",
        async {
            let rig = Rig::new();
            let (volume, directory, source) = volume_and_source(&rig, "inside");
            let before = under(source.clone());
            let (supervisor, _) = rig.opened().await;
            let (from, once) = (source.clone(), Once::new());
            let target = directory.join("inside");
            before_removal(&supervisor, move || {
                once.call_once(|| bind(&from, &target));
                Ok(())
            });
            let detail = "inside is a mount point".to_owned();
            let reason = KeptReason::RemovalFailed { detail };
            starts_with(&supervisor, volume, reason).await;
            assert_eq!(under(source), before);
            assert!(directory.join(RECORD_FILE).exists());
        },
    );
}

#[test]
fn a_forget_of_a_deleted_volume_crosses_no_mount() {
    in_private_mounts("a_forget_of_a_deleted_volume_crosses_no_mount", async {
        let rig = Rig::new();
        let (volume, directory, source) = volume_and_source(&rig, "more/inside");
        bind(&source, &directory.join("more/inside"));
        let before = under(source.clone());
        let (supervisor, _) = rig.opened().await;
        let stopped = supervisor.forget(volume, ForgetMode::VolumeDeleted).await;
        assert!(matches!(stopped, Err(Error::Removal { .. })), "{stopped:?}");
        assert_eq!(under(source), before);
        assert!(directory.join(Rig::bare(1).write.data).exists());
        assert!(directory.join(RECORD_FILE).exists());
    });
}

#[test]
fn a_delete_that_a_mount_refuses_writes_no_mark_after_a_boot() {
    in_private_mounts(
        "a_delete_that_a_mount_refuses_writes_no_mark_after_a_boot",
        async {
            let rig = Rig::new();
            let (volume, directory, source) = volume_and_source(&rig, "more/inside");
            bind(&source, &directory.join("more/inside"));
            let before = std::fs::read(directory.join(RECORD_FILE)).unwrap();
            let (supervisor, _) = rig.opened().await;
            let refused = supervisor.forget(volume, ForgetMode::VolumeDeleted).await;
            assert!(matches!(refused, Err(Error::Removal { .. })), "{refused:?}");
            let after = std::fs::read(directory.join(RECORD_FILE)).unwrap();
            assert_eq!(after, before);
        },
    );
}

#[test]
fn a_delete_of_a_stopped_volume_that_a_mount_refuses_writes_no_mark() {
    in_private_mounts(
        "a_delete_of_a_stopped_volume_that_a_mount_refuses_writes_no_mark",
        async {
            let rig = Rig::new();
            let (supervisor, _) = rig.start().await;
            let spec = rig.spec(1);
            supervisor.serve(spec.clone()).await.unwrap();
            supervisor.stop(spec.id, StopMode::Forced).await.unwrap();
            let directory = rig.config.directory_of(spec.id);
            bind(&directory, &directory);
            let before = std::fs::read(directory.join(RECORD_FILE)).unwrap();
            let refused = supervisor.forget(spec.id, ForgetMode::VolumeDeleted).await;
            assert!(matches!(refused, Err(Error::Removal { .. })), "{refused:?}");
            let after = std::fs::read(directory.join(RECORD_FILE)).unwrap();
            assert_eq!(after, before);
        },
    );
}

#[test]
fn a_mount_that_lands_before_the_rest_mark_gets_no_mark() {
    in_private_mounts(
        "a_mount_that_lands_before_the_rest_mark_gets_no_mark",
        async {
            let rig = Rig::new();
            let (supervisor, _) = rig.start().await;
            let spec = rig.spec(1);
            supervisor.serve(spec.clone()).await.unwrap();
            let reached = Arc::new(Notify::new());
            *lock(&supervisor.inner.stop_at) = Some((Step::RestAsked, Arc::clone(&reached)));
            let (one, volume) = (supervisor.clone(), spec.id);
            let rest = tokio::spawn(async move { one.rest(volume, Duration::from_secs(5)).await });
            reached.notified().await;
            let directory = rig.config.directory_of(volume);
            bind(&directory, &directory);
            *lock(&supervisor.inner.stop_at) = None;
            supervisor.inner.go.notify_one();
            let refused = rest.await.unwrap();
            assert!(
                matches!(refused, Err(Error::Directory { .. })),
                "{refused:?}"
            );
            assert!(!rig.record(volume).unwrap().at_rest);
        },
    );
}

#[test]
fn a_repeated_rest_looks_for_a_mount_before_it_confirms_the_mark() {
    in_private_mounts(
        "a_repeated_rest_looks_for_a_mount_before_it_confirms_the_mark",
        async {
            let rig = Rig::new();
            let (supervisor, _) = rig.start().await;
            let spec = rig.spec(1);
            supervisor.serve(spec.clone()).await.unwrap();
            let volume = spec.id;
            let reached = Arc::new(Notify::new());
            *lock(&supervisor.inner.stop_at) = Some((Step::RestUnconfirmed, Arc::clone(&reached)));
            let one = supervisor.clone();
            let rest = tokio::spawn(async move { one.rest(volume, Duration::from_secs(5)).await });
            reached.notified().await;
            // The confirm of the first call is not made.
            *lock(&supervisor.inner.at_change) = Some(Arc::new(|| {
                Err(std::io::Error::other("the record cannot be written"))
            }));
            *lock(&supervisor.inner.stop_at) = None;
            supervisor.inner.go.notify_one();
            rest.await.unwrap().unwrap_err();
            *lock(&supervisor.inner.at_change) = None;
            assert!(rig.record(volume).unwrap().rest_unconfirmed);
            let directory = rig.config.directory_of(volume);
            bind(&directory, &directory);
            let refused = supervisor.rest(volume, Duration::from_secs(5)).await;
            assert!(
                matches!(refused, Err(Error::Directory { .. })),
                "{refused:?}"
            );
            assert!(!rig.record(volume).unwrap().at_rest);
        },
    );
}

#[test]
fn a_failed_start_over_a_mount_gets_no_rest_mark() {
    in_private_mounts("a_failed_start_over_a_mount_gets_no_rest_mark", async {
        let rig = Rig::new();
        let (supervisor, _) = rig.start().await;
        let spec = rig.spec(1);
        *lock(&rig.host.how) = How::FailStart;
        let reached = Arc::new(Notify::new());
        *lock(&supervisor.inner.stop_at) = Some((Step::FailedStartEnded, Arc::clone(&reached)));
        let (one, volume) = (supervisor.clone(), spec.id);
        let failed = tokio::spawn(async move { one.serve(spec).await });
        reached.notified().await;
        let directory = rig.config.directory_of(volume);
        bind(&directory, &directory);
        *lock(&supervisor.inner.stop_at) = None;
        supervisor.inner.go.notify_one();
        failed.await.unwrap().unwrap_err();
        let record = rig.record(volume).unwrap();
        assert!(!record.at_rest && !record.rest_unconfirmed, "{record:?}");
    });
}
