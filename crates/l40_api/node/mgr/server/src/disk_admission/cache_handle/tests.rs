use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Instant;

use super::*;

const GIB: u64 = 1024 * 1024 * 1024;

fn enabled() -> CacheDiskAdmissionConfig {
    CacheDiskAdmissionConfig {
        enabled: true,
        ..CacheDiskAdmissionConfig::default()
    }
}

/// The unwritten bytes and unreadable entries the monitor last listed. A
/// decision shows them only beside a measurement of the real cache disk, which
/// a test host does not have, so they are read from the monitor itself.
fn listed(handle: &CacheDiskAdmissionHandle) -> (u64, u64) {
    let text = format!("{:?}", handle.monitor);
    let number = |field: &str| {
        text.split_once(field)
            .and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|digits| digits.parse().ok())
            .expect(field)
    };
    (number("unwritten_bytes: "), number("unreadable_entries: "))
}

#[test]
fn a_new_handle_lists_the_node_volume_folder() {
    let handle = CacheDiskAdmissionHandle::new(enabled(), true);

    // The monitor has no reader for its folder, so its debug text is read.
    let folder = Path::new(pplx_space_host_layout::paths::VOLUME_FILE_DIR);
    let monitor = format!("{:?}", handle.monitor);
    assert!(
        monitor.contains(&format!("volume_root: Some({folder:?}),")),
        "{monitor}"
    );
}

#[test]
fn a_new_handle_with_volumes_off_lists_no_folder() {
    let handle = CacheDiskAdmissionHandle::new(enabled(), false);

    let monitor = format!("{:?}", handle.monitor);
    assert!(monitor.contains("volume_root: None,"), "{monitor}");
}

#[tokio::test]
async fn a_node_with_no_volume_folder_has_listed_nothing_at_its_first_answer() {
    let parent = tempfile::tempdir().unwrap();
    let mut handle = CacheDiskAdmissionHandle::new(enabled(), true);
    handle.set_monitor(CacheDiskAdmissionMonitor::new(parent.path().join("absent")));

    // The result is the disk probe's, which fails on a host with no cache disk.
    let _ = handle.first_refresh().await;

    assert_eq!(listed(&handle), (0, 0));
}

/// The start waits for its first listing, also when that takes a while.
#[tokio::test]
async fn the_first_answer_waits_for_a_long_first_listing() {
    const VOLUMES: u64 = 5_000;
    let root = tempfile::tempdir().unwrap();
    for number in 0..VOLUMES {
        sparse_volume(root.path(), &number.to_string());
    }
    let mut handle = CacheDiskAdmissionHandle::new(enabled(), true);
    handle.set_monitor(CacheDiskAdmissionMonitor::new(root.path().to_path_buf()));

    // The result is the disk probe's, which fails on a host with no cache disk.
    let _ = handle.first_refresh().await;

    assert_eq!(listed(&handle), (VOLUMES * GIB, 0));
}

/// Yields until `done`, moving the paused clock by `step` each time.
async fn until(what: &str, step: Duration, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::advance(step).await;
        tokio::task::yield_now().await;
    }
}

fn sparse_volume(root: &Path, name: &str) {
    std::fs::create_dir(root.join(name)).unwrap();
    std::fs::File::create(root.join(name).join("disk.img"))
        .unwrap()
        .set_len(GIB)
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_timer_counts_a_new_volume_and_probes_while_a_listing_hangs() {
    const TICK: Duration = CACHE_DISK_ADMISSION_REFRESH_INTERVAL;
    let root = tempfile::tempdir().unwrap();
    // Each listing waits for one message.
    let (allow_listing, listing_allowed) = mpsc::channel::<()>();
    let mut handle = CacheDiskAdmissionHandle::new(enabled(), true);
    handle.set_monitor(CacheDiskAdmissionMonitor::new(root.path().to_path_buf()));
    handle.before_listing = Some(Arc::new(Mutex::new(listing_allowed)));
    let probes = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&probes);
    let probed = move || probes.load(Ordering::SeqCst);
    let shutdown = CancellationToken::new();
    let refresh_loop = handle.start_refresh_loop("test", shutdown.clone(), move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    });

    until("a probe before any listing", Duration::ZERO, || {
        probed() > 0
    })
    .await;
    allow_listing.send(()).unwrap();
    until("the first listing", Duration::ZERO, || {
        listed(&handle) == (0, 0)
    })
    .await;

    sparse_volume(root.path(), "made-after-start");
    allow_listing.send(()).unwrap();
    until("the timer to count the new volume", TICK, || {
        listed(&handle) == (GIB, 0)
    })
    .await;

    // No message now, so the next listing hangs.
    sparse_volume(root.path(), "made-while-hanging");
    let before = probed();
    until("two more probes", TICK, || probed() >= before + 2).await;
    assert_eq!(listed(&handle), (GIB, 0));

    allow_listing.send(()).unwrap();
    until("the held listing to finish", TICK, || {
        listed(&handle) == (2 * GIB, 0)
    })
    .await;

    // Frees a listing that may be waiting, so the runtime can stop.
    drop(allow_listing);
    shutdown.cancel();
    refresh_loop.await.unwrap();
}

/// With volumes off the start waits for its one look, however long that takes.
#[tokio::test]
async fn with_volumes_off_the_start_waits_for_a_slow_look() {
    let (finish_look, look_finishes) = mpsc::channel::<()>();
    let mut handle = CacheDiskAdmissionHandle::new(enabled(), false);
    handle.before_look = Some(Arc::new(Mutex::new(look_finishes)));
    let started = handle.clone();
    let start = tokio::spawn(async move { started.first_refresh().await });

    // Longer than a start with volumes on waits for its listing.
    tokio::time::sleep(FIRST_VOLUME_LISTING_WAIT + Duration::from_millis(500)).await;
    assert!(!start.is_finished());

    finish_look.send(()).unwrap();
    // The result is the disk probe's, which fails on a host with no cache disk.
    let _ = start.await.unwrap();
    assert_eq!(handle.looks.load(Ordering::SeqCst), 1);
}

/// With volumes off each tick takes one look at the disk. With volumes on the
/// listing is a second one.
#[tokio::test(start_paused = true)]
async fn the_volume_listing_is_a_second_look_only_with_volumes_on() {
    for (volume_devices, looks_per_tick, ticks) in [(false, 1, 3), (true, 2, 1)] {
        let root = tempfile::tempdir().unwrap();
        let mut handle = CacheDiskAdmissionHandle::new(enabled(), volume_devices);
        handle.set_monitor(
            CacheDiskAdmissionMonitor::new(root.path().to_path_buf()).with_volumes(volume_devices),
        );
        let looks = Arc::clone(&handle.looks);
        let probes = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&probes);
        let shutdown = CancellationToken::new();
        let refresh_loop = handle.start_refresh_loop("test", shutdown.clone(), move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
        });

        for tick in 1..=ticks {
            until("the probe of a tick", Duration::ZERO, || {
                probes.load(Ordering::SeqCst) == tick
            })
            .await;
            assert_eq!(
                looks.load(Ordering::SeqCst),
                tick * looks_per_tick,
                "volumes {volume_devices}, tick {tick}"
            );
            tokio::time::advance(CACHE_DISK_ADMISSION_REFRESH_INTERVAL).await;
        }

        shutdown.cancel();
        refresh_loop.await.unwrap();
    }
}
