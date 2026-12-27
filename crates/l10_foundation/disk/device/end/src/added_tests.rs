//! Tests of the end of a device, without a device and without its driver.

use std::{
    ffi::OsString,
    fs,
    future::Future,
    io,
    num::{NonZeroI32, NonZeroU64},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    pin::Pin,
    time::Duration,
};

use tokio::time::Instant;

use crate::{
    BeforeStop, DeviceCall, DeviceCalls, DeviceRead, DeviceTarget, EndFailure, EndHow, EndOutcome,
    EndRequest, Launched, Launcher, end_volume_device, note::Note, prepare_end, program::settle,
};

/// A folder of one test, removed when it is dropped.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let name = format!("device-end-{}-{name}", std::process::id());
        let path = std::env::temp_dir().join(name);
        fs::create_dir(&path).expect("a new folder");
        Self(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        drop(fs::remove_dir_all(&self.0));
    }
}

fn request(note_dir: &Path) -> EndRequest {
    EndRequest {
        note_dir: note_dir.into(),
        write_file: note_dir.join("written"),
        claim_dir: note_dir.into(),
        dev_id: 7,
        owner_tag: NonZeroU64::MIN,
        how: EndHow::Clean,
        server_pid: None,
        after_kill: false,
        limit: Duration::from_secs(5),
    }
}

/// No device has the number.
struct NoDevice;

impl DeviceCalls for NoDevice {
    fn read_device(&self, _: u32, _: Duration) -> DeviceCall<'_, Result<DeviceRead, EndFailure>> {
        Box::pin(async { Ok(DeviceRead::NoDevice) })
    }

    fn end_device<'a>(
        &'a self,
        _: &'a DeviceTarget,
        _: BeforeStop<'a>,
        _: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        Box::pin(async { EndOutcome::Gone })
    }

    fn end_device_after_stop<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        self.end_device(device, before_stop, limit)
    }

    fn give_up_device<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        self.end_device(device, before_stop, limit)
    }
}

#[test]
fn a_limit_past_what_the_clock_holds_is_taken_as_the_longest_one() {
    let folder = Folder::new("limit");
    let mut request = request(&folder.0);
    request.limit = Duration::MAX;
    let boot_id = folder.0.join("boot-id");
    fs::write(&boot_id, "boot").unwrap();
    let answer = settle(&request, &NoDevice, &boot_id);
    assert_eq!(answer.outcome, EndOutcome::Gone);
}

struct NeverStarts;

impl Launcher for NeverStarts {
    fn run<'a>(
        &'a self,
        _: &'a Path,
        _: &'a [OsString],
        _: Duration,
    ) -> Pin<Box<dyn Future<Output = Launched> + Send + 'a>> {
        Box::pin(async { Launched::NotStarted(io::ErrorKind::NotFound.into()) })
    }

    fn gone<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
}

/// The server can be a process of another pid namespace with the id of the
/// caller. This process serves no device, so the program is started.
#[test]
fn a_server_with_the_process_id_of_the_caller_is_not_taken_for_the_caller() {
    let folder = Folder::new("pid");
    let mut request = request(&folder.0);
    let own_pid = i32::try_from(std::process::id()).unwrap();
    request.server_pid = NonZeroI32::new(own_pid);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let ended = runtime.block_on(end_volume_device(
        &NeverStarts,
        Path::new("unused"),
        request,
    ));
    let not_started = EndFailure::NotStarted(io::ErrorKind::NotFound);
    assert_eq!(ended.outcome, EndOutcome::Failed(not_started));
}

/// A note and its clearing give up no space, so that the next note finds it on
/// a full disk too. Needs a file system that can swap two names.
#[test]
fn a_note_and_its_clearing_keep_the_space_of_both_files() {
    let folder = Folder::new("space");
    prepare_end(&folder.0).unwrap();
    let files = || {
        let mut inodes: Vec<u64> = ["stop-sent", "stop-sent.new"]
            .map(|name| fs::metadata(folder.0.join(name)).unwrap())
            .iter()
            .inspect(|file| assert!(file.len() >= 4096 && file.blocks() >= 8))
            .map(MetadataExt::ino)
            .collect();
        inodes.sort_unstable();
        inodes
    };
    let prepared = files();
    let boot_id = folder.0.join("boot-id");
    fs::write(&boot_id, "boot").unwrap();
    let mut note = Note::open(&request(&folder.0), &boot_id, None);
    note.before_stop(Instant::now() + Duration::from_secs(5))
        .unwrap();
    assert_eq!(files(), prepared);
    note.settle(EndOutcome::Gone);
    assert_eq!(files(), prepared);
    let left = fs::read(folder.0.join("stop-sent")).unwrap();
    assert!(left.iter().all(|byte| *byte == 0));
}
