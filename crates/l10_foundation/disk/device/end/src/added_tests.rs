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
    BeforeStop, DeviceCall, DeviceCalls, DeviceRead, DeviceState, DeviceTarget, DiskSize,
    EndFailure, EndHow, EndOutcome, EndRequest, IoStep, Launched, Launcher, NoteFault, NoteState,
    end_volume_device,
    note::Note,
    prepare_end,
    program::{end, settle},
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

/// A note that names no device reads as damaged, not as that of another
/// device, which would let a stop go out.
#[test]
fn a_note_with_a_bad_field_counts_for_this_device() {
    let folder = Folder::new("fields");
    let request = request(&folder.0);
    let boot_id = folder.0.join("boot-id");
    fs::write(&boot_id, "boot").unwrap();
    let open = |fields: &str| {
        let note = format!("ublk-stop-sent-1 {fields} end\n");
        fs::write(folder.0.join("stop-sent"), note).unwrap();
        Note::open(&request, &boot_id, None)
    };
    for fields in [
        "boot invalid",
        "boot 2",
        "boot 2 x",
        "boot 0 7",
        "boot +2 7",
        "boot 2 4294967296",
        "boot 2 7 8",
        " 2 7",
    ] {
        let mut note = open(fields);
        assert!(note.is_from_before(), "{fields:?}");
        assert_eq!(
            note.settle(EndOutcome::NotKnown),
            NoteState::NotWritten(NoteFault::Damaged),
            "{fields:?}"
        );
    }
    assert!(!open("boot 2 7").is_from_before(), "a note of another tag");
}

/// The open of the lock and the read of the boot id can hang. The call must
/// still answer by its limit, and a lock that it has stays taken.
#[test]
fn a_set_up_that_hangs_is_answered_by_the_limit() {
    for hangs in ["boot-id", "stop-lock"] {
        let folder = Folder::new(&format!("hangs-{hangs}"));
        let fifo = folder.0.join(hangs);
        let mode = rustix::fs::Mode::from_raw_mode(0o600);
        rustix::fs::mknodat(rustix::fs::CWD, &fifo, rustix::fs::FileType::Fifo, mode, 0).unwrap();
        let mut request = request(&folder.0);
        request.limit = Duration::from_millis(200);
        let boot_id = folder.0.join("boot-id");
        if hangs != "boot-id" {
            fs::write(&boot_id, "boot").unwrap();
        }
        let (done, answer) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(settle(&request, &NoDevice, &boot_id)));
        let answer = answer.recv_timeout(Duration::from_secs(10));
        if hangs == "boot-id" {
            let lock = fs::File::open(folder.0.join("stop-lock")).unwrap();
            let operation = rustix::fs::FlockOperation::NonBlockingLockExclusive;
            assert_eq!(
                rustix::fs::flock(&lock, operation),
                Err(rustix::io::Errno::WOULDBLOCK)
            );
        }
        // Lets the thread that hangs go on.
        drop(fs::OpenOptions::new().read(true).write(true).open(&fifo));
        let answer = answer.expect("an answer by the limit");
        let failed = EndFailure::Io {
            step: IoStep::Start,
            errno: None,
        };
        assert_eq!(answer.outcome, EndOutcome::Failed(failed), "{hangs}");
    }
}

/// The read ends late, and then the call that ends the device never does.
struct Late;

impl DeviceCalls for Late {
    fn read_device(
        &self,
        _: u32,
        limit: Duration,
    ) -> DeviceCall<'_, Result<DeviceRead, EndFailure>> {
        Box::pin(async move {
            tokio::time::sleep(limit + Duration::from_millis(90)).await;
            Ok(DeviceRead::Device {
                owner_tag: 1,
                state: DeviceState::Dead,
                disk: DiskSize::Sectors(0),
            })
        })
    }

    fn end_device<'a>(
        &'a self,
        _: &'a DeviceTarget,
        _: BeforeStop<'a>,
        _: Duration,
    ) -> DeviceCall<'a, EndOutcome> {
        Box::pin(std::future::pending())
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

/// The caller waits 200 ms past the limit. Calls that overrun one after the
/// other must not push the answer past that.
#[test]
fn calls_that_overrun_do_not_add_up_past_the_callers_wait() {
    let folder = Folder::new("overrun");
    let mut request = request(&folder.0);
    // Long enough that each call's own allowance is at its cap.
    request.limit = Duration::from_millis(2400);
    let boot_id = folder.0.join("boot-id");
    fs::write(&boot_id, "boot").unwrap();
    let mut note = Note::open(&request, &boot_id, None);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let start = Instant::now();
    let outcome = runtime.block_on(end(&request, &Late, &mut note, start + request.limit));
    let over = start.elapsed().saturating_sub(request.limit);
    assert_eq!(outcome, EndOutcome::NotKnown);
    assert!(over < Duration::from_millis(170), "{over:?}");
}

/// What the calls used of the allowance is not spent a second time on the
/// clearing of the note.
#[test]
fn the_wait_for_a_note_to_clear_ends_with_the_call() {
    let folder = Folder::new("clear");
    let request = request(&folder.0);
    let boot_id = folder.0.join("boot-id");
    fs::write(&boot_id, "boot").unwrap();
    fs::write(
        folder.0.join("stop-sent"),
        "ublk-stop-sent-1 boot 1 7 end\n",
    )
    .unwrap();
    let mut note = Note::open(&request, &boot_id, None);
    let _write = note.hang_a_write();
    note.answer_by(Instant::now());
    let start = Instant::now();
    let _state = note.settle(EndOutcome::Gone);
    let waited = start.elapsed();
    assert!(waited < Duration::from_millis(200), "{waited:?}");
}
