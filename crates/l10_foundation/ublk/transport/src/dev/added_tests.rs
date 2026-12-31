//! Tests of the delete that a build sends for a device that it did not start.
//! The control port is scripted and the char device does not exist.

use std::fs::File;
use std::io;
use std::num::NonZeroU64;
use std::os::fd::AsFd;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;

use super::{DevError, QueueWorkers, UVMUblkDevBuilder, sealed};
use crate::ctrl::scripted_port::{Reply, ScriptedCtrlPort};
use crate::served::CharDev;
use crate::{
    CtrlError, CtrlLimits, CtrlOp, DevLimits, DeviceTarget, IOBuffer, QueueReport, ServerLock,
    UVMUblkCtrl, UVMUblkCtrlBuilder, UVMUblkTarget, WriteGuard, WriteMethod, basic_params,
};

fn private_dir() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let only_ours = std::fs::Permissions::from_mode(0o700);
    let mut builder = tempfile::Builder::new();
    builder.permissions(only_ours).tempdir().unwrap()
}

type Done = QueueReport;

#[derive(Default)]
struct Spawns {
    /// Qid, the queue count and id of the device info, and whether the file
    /// is the char device of the test.
    calls: Vec<(u16, u16, u32, bool)>,
    done: Vec<Done>,
    /// The share of the char device that each spawn got.
    cdevs: Vec<Weak<CharDev>>,
}

#[derive(Clone, Default)]
struct FakeWorkers {
    spawns: Arc<Mutex<Spawns>>,
    fail_at: Option<u16>,
    /// What the spawn does with the report of queue 0 before it returns.
    at_spawn: Option<fn(QueueReport)>,
}

impl sealed::Sealed for FakeWorkers {}

impl<T: UVMUblkTarget> QueueWorkers<T> for FakeWorkers {
    fn spawn(
        &self,
        qid: u16,
        info: ublk_sys::ublksrv_ctrl_dev_info,
        cdev: Arc<CharDev>,
        _tgt: DeviceTarget<T>,
        done: Done,
    ) -> io::Result<()> {
        let mut spawns = self
            .spawns
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?;
        let len = File::from(cdev.as_fd().try_clone_to_owned()?)
            .metadata()?
            .len();
        spawns.cdevs.push(Arc::downgrade(&cdev));
        spawns
            .calls
            .push((qid, info.nr_hw_queues, info.dev_id, len == 77));
        if self.fail_at == Some(qid) {
            return Err(io::Error::from_raw_os_error(libc::EAGAIN));
        }
        match self.at_spawn.filter(|_| qid == 0) {
            Some(at_spawn) => at_spawn(done),
            None => spawns.done.push(done),
        }
        Ok(())
    }
}

const OWNER: NonZeroU64 = NonZeroU64::new(0x5ace).unwrap();

/// The reply that writes the device info of device 7 with 3 queues.
fn info(state: u16) -> Reply {
    info_with(state, 0)
}

/// The same, with the feature flags `flags`.
fn info_with(state: u16, flags: u64) -> Reply {
    info_of(state, flags, 1)
}

/// The same, with the server id `pid`.
fn info_of(state: u16, flags: u64, pid: u32) -> Reply {
    info_tagged(state, flags, pid, OWNER.get())
}

/// The same, with the owner tag `tag`.
fn info_tagged(state: u16, flags: u64, pid: u32, tag: u64) -> Reply {
    let mut bytes = Vec::new();
    for field in [3u16, 4, state, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    for field in [4096u32, 7, pid, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    for field in [flags, tag, 0, 0, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    assert_eq!(bytes.len(), size_of::<ublk_sys::ublksrv_ctrl_dev_info>());
    Reply::writes(&bytes)
}

fn ctrl(port: &Arc<ScriptedCtrlPort>, dev_id: u32) -> UVMUblkCtrl<Arc<ScriptedCtrlPort>> {
    UVMUblkCtrlBuilder::new()
        .dev_id(dev_id)
        .owner_tag(OWNER)
        .nr_queues(3)
        .depth(4)
        .with_port(Arc::clone(port), CTRL_LIMITS)
        .of_its_own_process()
}

const COMMAND_END_LIMIT: Duration = Duration::from_secs(10);

const CTRL_LIMITS: CtrlLimits = CtrlLimits::new(COMMAND_END_LIMIT);

const LIMITS: DevLimits = DevLimits {
    queue_setup: Duration::from_secs(10),
    cdev_open: Duration::from_millis(1600),
};

fn ops(port: &ScriptedCtrlPort) -> Vec<u32> {
    port.sent().into_iter().map(|sent| sent.op).collect()
}

/// A writable target on the lock of its write file.
struct Locked(&'static ServerLock);

impl UVMUblkTarget for Locked {
    const DEV_NAME: &'static str = "locked";

    fn write_method(&self) -> WriteMethod {
        WriteMethod::SystemCall
    }

    fn write_guard(&self) -> WriteGuard {
        WriteGuard::Lock(self.0)
    }

    fn ublk_dev_params(&self, _info: &ublk_sys::ublksrv_ctrl_dev_info) -> ublk_sys::ublk_params {
        basic_params(8, 4096, false, true)
    }

    async fn handle_io_request(
        &self,
        _qid: u16,
        _tag: u16,
        _io_desc: ublk_sys::ublksrv_io_desc,
        _buf: &mut IOBuffer,
    ) -> i32 {
        0
    }
}

/// A builder for a target on `lock`, on a port that answers `replies`.
fn on_lock(
    lock: &'static ServerLock,
    replies: impl IntoIterator<Item = Reply>,
    cdev_path: &std::path::Path,
) -> (
    Arc<ScriptedCtrlPort>,
    UVMUblkDevBuilder<Locked, Arc<ScriptedCtrlPort>, FakeWorkers>,
) {
    let port = Arc::new(ScriptedCtrlPort::new(replies));
    let mut builder = UVMUblkDevBuilder::new(ctrl(&port, 7), FakeWorkers::default(), LIMITS)
        .set_target(Locked(lock));
    builder.cdev_path = Some(cdev_path.to_path_buf());
    (port, builder)
}

/// A lock, and the claim file of its volume as another process has it open.
fn a_lock_and_its_claim() -> (tempfile::TempDir, &'static ServerLock, Arc<File>) {
    let dir = private_dir();
    let path = dir.path().join("written");
    File::create(&path).unwrap();
    let lock = crate::server_lock::taken(&path);
    let claim = crate::claim_place::claim_path(lock.write_file());
    assert!(claim.exists(), "{}", claim.display());
    let other = File::options().read(true).write(true).open(claim).unwrap();
    (dir, lock, Arc::new(other))
}

/// Whether the claim is held by someone else than `other`.
fn is_claimed(other: &File) -> bool {
    let free = crate::server_lock::try_lock(other).is_ok();
    if free {
        other.unlock().unwrap();
    }
    !free
}

#[tokio::test(start_paused = true)]
async fn a_delete_after_a_failed_open_sends_nothing_under_a_claim_of_another() {
    let (dir, lock, other) = a_lock_and_its_claim();
    crate::server_lock::try_lock(&other).unwrap();
    let (port, builder) = on_lock(lock, [info(0)], &dir.path().join("absent"));
    let built = builder.build().await.map(|_| ());
    assert!(
        matches!(
            built,
            Err(DevError::CdevNotDeleted {
                delete: CtrlError::EndNotKnown { op: CtrlOp::DelDev },
                ..
            })
        ),
        "{built:?}"
    );
    assert_eq!(ops(&port).len(), 1, "only the add");
    assert!(lock.end_not_known());
}

#[tokio::test(start_paused = true)]
async fn a_delete_after_a_failed_open_holds_the_claim_while_it_sends() {
    let (dir, lock, other) = a_lock_and_its_claim();
    let gone = Reply::completes(-libc::ENODEV);
    let replies = [info(0), info(0), Reply::completes(0), gone];
    let (port, builder) = on_lock(lock, replies, &dir.path().join("absent"));
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (note, claim) = (Arc::clone(&seen), Arc::clone(&other));
    port.on_submit(move |_| note.lock().unwrap().push(is_claimed(&claim)));
    let built = builder.build().await.map(|_| ());
    assert!(matches!(built, Err(DevError::OpenCdev { .. })), "{built:?}");
    // The add, then the read, the delete and the read after it.
    assert_eq!(*seen.lock().unwrap(), [false, true, true, true]);
    assert!(!is_claimed(&other));
}

#[tokio::test(start_paused = true)]
async fn a_delete_after_a_failed_open_keeps_the_claim_of_a_command_with_no_end() {
    let lost = || Reply::completes(0).and_is_lost();
    for replies in [vec![info(0), lost()], vec![info(0), info(0), lost()]] {
        let (dir, lock, other) = a_lock_and_its_claim();
        let (_port, builder) = on_lock(lock, replies, &dir.path().join("absent"));
        let built = builder.build().await.map(|_| ());
        assert!(
            matches!(built, Err(DevError::CdevNotDeleted { .. })),
            "{built:?}"
        );
        assert!(is_claimed(&other));
    }
}

#[test]
fn the_end_of_a_queue_is_read_while_a_subscriber_blocks() {
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    let (read, at_read) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let (failures, _stored) = tokio::sync::watch::channel(None);
        let (done, result) = tokio::sync::oneshot::channel();
        let (report, _call) = QueueReport::new(0, failures, done, LIMITS.queue_setup, None);
        report.end(Err(super::QueueWorkError::NoResult));
        // Every log from here on waits for the release.
        crate::log_order_tests::on_log(move |_| {
            let _ = blocked.recv();
        });
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let ended = super::Queue::Running(result).poll_end(&mut context);
        read.send(ended).unwrap();
    });
    let ended = at_read.recv_timeout(Duration::from_secs(10));
    // Released before the check, so that a failed check leaves no thread waiting.
    drop(release);
    reader.join().unwrap();
    assert_eq!(ended, Ok(true));
}
