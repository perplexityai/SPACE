#![cfg(test)]

//! The lock of a record's directory and other processes.
//!
//! These tests are a program of their own: a process that is started holds,
//! for a moment, a copy of every file that the test program has open, and so would
//! hold the locks of other tests.

use std::fs::File;
use std::io::{BufRead as _, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use pplx_space_disk_record::{
    LOCK_FILE, Phase, RECORD_FILE, Record, RecordDir, RecordError, WriteFile,
};
use uuid::Uuid;

/// A second process that holds the lock of a directory until this is dropped.
struct Holder(Child);

impl Holder {
    fn of(directory: &Path) -> Self {
        let path = directory.join(LOCK_FILE);
        let mut command = Command::new("flock");
        command.arg("--exclusive").arg(&path);
        command.args(["sh", "-c", "echo up; exec cat"]);
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut holder = Self(command.spawn().unwrap());
        // `flock` runs the command once it has the lock, so its word says
        // that it holds it. A probe of the lock cannot: a process that the
        // other test starts holds, until its exec, a copy of a lock file that
        // was just closed here.
        let mut up = String::new();
        let out = holder.0.stdout.as_mut().unwrap();
        BufReader::new(out).read_line(&mut up).unwrap();
        assert_eq!(up, "up\n");
        holder
    }
}

impl Drop for Holder {
    fn drop(&mut self) {
        // The end of its input ends the process, and that frees the lock.
        drop(self.0.stdin.take());
        let _ = self.0.wait();
    }
}

fn record() -> Record {
    Record {
        boot_id: "boot-a".into(),
        volume_id: "volume-a".into(),
        holder: "holder-a".into(),
        bind_counter: 7,
        list_version: 3,
        node_counter: 5,
        serve_counter: 4,
        layers: Vec::new(),
        write: WriteFile {
            id: Uuid::from_u128(1000),
            parent: None,
            data: "write.data".into(),
            index: "write.index".into(),
        },
        device_id: 9,
        owner_tag: 11,
        phase: Phase::Starting,
        at_rest: false,
        flushed_at_stop: false,
        file_system_made: false,
        writes_in_doubt: false,
        rest_asked: false,
        recoveries: Vec::new(),
        deleted: false,
        coming_write: None,
        held_seal: None,
    }
}

#[test]
fn a_change_gives_up_while_another_process_keeps_the_lock() {
    let temp = tempfile::tempdir().unwrap();
    let dir = RecordDir::open(temp.path()).unwrap();
    let start = record();
    dir.create(&start).unwrap();
    let file = || std::fs::read(temp.path().join(RECORD_FILE)).unwrap();
    let before = file();
    let holder = Holder::of(temp.path());
    let (sent, answer) = mpsc::channel();
    let (path, old) = (temp.path().to_owned(), start.clone());
    thread::spawn(move || {
        let dir = RecordDir::open(&path).unwrap();
        sent.send(dir.set_phase(&old.identity(), Phase::Stopping))
    });
    // A change that waits with no limit fails here, and does not hang.
    let refused = answer.recv_timeout(Duration::from_secs(20)).unwrap();
    assert!(matches!(refused, Err(RecordError::Busy)), "{refused:?}");
    assert_eq!(file(), before);
    drop(holder);
    dir.set_phase(&start.identity(), Phase::Stopping).unwrap();
}

/// A process that runs until its input ends, started the way that passes on
/// every open file that is not closed at exec.
fn running() -> Child {
    let mut command = Command::new("sh");
    command.args(["-c", "echo up; exec cat"]);
    command.stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    // Its word says that it is past its start.
    let mut up = String::new();
    let out = child.stdout.as_mut().unwrap();
    BufReader::new(out).read_line(&mut up).unwrap();
    assert_eq!(up, "up\n");
    child
}

/// The open files of `child` that are `path`.
fn holds(child: &Child, path: &Path) -> usize {
    let open = std::fs::read_dir(format!("/proc/{}/fd", child.id())).unwrap();
    open.filter_map(|entry| std::fs::read_link(entry.unwrap().path()).ok())
        .filter(|target| target == path)
        .count()
}

#[test]
fn a_process_started_during_changes_holds_no_copy_of_the_lock_file() {
    let temp = tempfile::tempdir().unwrap();
    let dir = RecordDir::open(temp.path()).unwrap();
    let start = record();
    dir.create(&start).unwrap();
    let path = temp.path().canonicalize().unwrap().join(LOCK_FILE);
    let probe = File::open(&path).unwrap();
    let stop = AtomicBool::new(false);
    let children = thread::scope(|scope| {
        // Changes back to back: the lock file is open nearly all the time.
        scope.spawn(|| {
            while !stop.load(SeqCst) {
                dir.set_phase(&start.identity(), Phase::Starting).unwrap();
            }
        });
        let asked = Instant::now();
        let (mut children, mut held) = (Vec::new(), 0);
        // Enough of them, and enough started while the lock was taken.
        while children.len() < 50 || held < 10 {
            assert!(asked.elapsed() < Duration::from_secs(60), "{held}");
            match probe.try_lock() {
                Ok(()) => probe.unlock().unwrap(),
                Err(_) => held += 1,
            }
            children.push(running());
        }
        stop.store(true, SeqCst);
        children
    });
    for mut child in children {
        assert_eq!(child.try_wait().unwrap(), None);
        assert_eq!(holds(&child, &path), 0);
        // The lock is free for a new holder while the process still runs.
        probe.try_lock().unwrap();
        probe.unlock().unwrap();
        drop(child.stdin.take());
        child.wait().unwrap();
    }
}
