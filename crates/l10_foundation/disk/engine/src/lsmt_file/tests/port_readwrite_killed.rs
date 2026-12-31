//! Tests of a read-write file whose process `SIGKILL` ends in a write. A test starts its
//! own test binary again. That child writes to an upper through [`Killing`], which raises
//! the signal at one point of the last write, and it notes each write that was answered.
//! The parent then opens the two files again: every answered write must read right, and
//! the last write must be taken when it is sent again.
//!
//! A killed process leaves in the page cache what it wrote, so these tests do not show
//! what is left after a power cut.

use super::port_readwrite_write::pattern;
use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::{LSMTFile, LayerInfo, RwLayout, create_file_rw};
use async_trait::async_trait;
use bytes::Bytes;
use nix::sys::signal::{Signal, raise};
use pplx_space_test_env::run_command;
use std::fs;
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Names the case that a child runs, and its directory.
const CASE: &str = "KILLED_WRITE_CASE";
const DIR: &str = "KILLED_WRITE_DIR";

const VIRTUAL_SIZE: u64 = 1024 * 1024;
/// The part of the virtual size that a test writes and reads.
const IMAGE: usize = 20 * 1024;
const RECORD: u64 = 16;

/// A write as offset, length and seed of its bytes.
type Span = (u64, usize, usize);

/// The writes that are answered before the signal. The third covers sectors of the first,
/// so a hybrid and a sparse upper write it in place.
const ANSWERED: [Span; 3] = [(0, 4096, 1), (8192, 1024, 2), (0, 512, 3)];
/// The last write to sectors that no write named yet.
const APPENDED: Span = (16384, 4096, 4);
/// The last write over sectors of the first.
const OVER: Span = (0, 4096, 5);

/// The seed of a last write whose bytes read as the trailer of a sealed layer.
const AS_TRAILER: usize = usize::MAX;

/// The bytes of a write. With [`AS_TRAILER`] they are one block: two fixed magic numbers
/// and the flags of a sealed data file.
fn bytes_of(len: usize, seed: usize) -> Vec<u8> {
    if seed != AS_TRAILER {
        return pattern(len, seed);
    }
    let mut block = vec![0; len];
    block[..8].copy_from_slice(b"LSMT\0\x01\x02\0");
    block[8..24].copy_from_slice(&[
        0x65, 0x7e, 0x63, 0xd2, 0x94, 0x44, 0x08, 0x4c, 0xa2, 0xd2, 0xc8, 0xec, 0x4f, 0xcf, 0xae,
        0x8a,
    ]);
    // A data file (2) that is sealed (4), in the trailer (the header bit is clear).
    block[28..32].copy_from_slice(&6u32.to_le_bytes());
    block
}

/// Where the signal is raised, in the last write.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Point {
    /// The data is written, and no byte of the record.
    BeforeRecord,
    /// The record is written, and the write is not answered.
    AfterRecord,
    /// The first bytes of the record are written.
    InRecord(usize),
    /// The first bytes of the data are written.
    InData(usize),
}

#[derive(Clone, Copy, Debug)]
struct Case {
    layout: RwLayout,
    point: Point,
    last: Span,
}

fn case(layout: RwLayout, point: Point, last: Span) -> Case {
    Case {
        layout,
        point,
        last,
    }
}

/// A `LocalFile` that, once armed, raises `SIGKILL` in its next write.
struct Killing {
    file: LocalFile,
    armed: AtomicBool,
    /// How many bytes of that write reach the file first. `None` is all of them.
    keep: Option<usize>,
}

impl Killing {
    fn new(path: &Path, keep: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            file: LocalFile::open_rw(path, false).unwrap(),
            armed: AtomicBool::new(false),
            keep,
        })
    }
}

#[async_trait]
impl VirtualFile for Killing {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.file.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        if !self.armed.load(Ordering::SeqCst) {
            return self.file.write_at(offset, data).await;
        }
        let kept = self.keep.unwrap_or(data.len());
        self.file.write_at(offset, &data[..kept]).await?;
        raise(Signal::SIGKILL).unwrap();
        unreachable!("SIGKILL ends the process before `raise` returns");
    }

    async fn size(&self) -> Result<u64> {
        self.file.size().await
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.file.truncate(size).await
    }
}

/// The child: the answered writes, then the write in which the signal is raised.
async fn write_until_killed(case: Case, dir: &Path) {
    let (on_data, keep) = match case.point {
        Point::InData(kept) => (true, Some(kept)),
        Point::InRecord(kept) => (false, Some(kept)),
        Point::BeforeRecord => (false, Some(0)),
        Point::AfterRecord => (false, None),
    };
    let data = Killing::new(&dir.join("data"), keep);
    let index = Killing::new(&dir.join("index"), keep);
    let file = LSMTFile::open(data.clone(), Some(index.clone()), None, vec![])
        .await
        .unwrap();
    let mut answered = fs::File::create(dir.join("answered")).unwrap();
    for (offset, len, seed) in ANSWERED {
        file.write_at(offset, &pattern(len, seed)).await.unwrap();
        writeln!(answered, "{offset} {len} {seed}").unwrap();
    }
    let lengths = lengths_of(dir);
    fs::write(dir.join("lengths"), format!("{} {}", lengths.0, lengths.1)).unwrap();

    let target = if on_data { data } else { index };
    target.armed.store(true, Ordering::SeqCst);
    let (offset, len, seed) = case.last;
    file.write_at(offset, &bytes_of(len, seed)).await.unwrap();
    writeln!(answered, "{offset} {len} {seed}").unwrap();
    // The signal ends the process. A process that is still here fails the parent.
    tokio::time::sleep(Duration::from_secs(5)).await;
}

/// The lengths of the data file and of the index file.
fn lengths_of(dir: &Path) -> (u64, u64) {
    let len = |name| fs::metadata(dir.join(name)).unwrap().len();
    (len("data"), len("index"))
}

fn apply(image: &mut [u8], offset: u64, bytes: &[u8]) {
    let start = usize::try_from(offset).unwrap();
    image[start..start + bytes.len()].copy_from_slice(bytes);
}

async fn open(dir: &Path) -> LSMTFile {
    let data = Arc::new(LocalFile::open_rw(dir.join("data"), false).unwrap());
    let index = Arc::new(LocalFile::open_rw(dir.join("index"), false).unwrap());
    LSMTFile::open(data, Some(index), None, vec![])
        .await
        .unwrap()
}

#[track_caller]
fn assert_image(got: &[u8], want: &[u8], what: &str) {
    assert_eq!(got.len(), want.len(), "{what}");
    let wrong = got.iter().zip(want).position(|(got, want)| got != want);
    assert_eq!(wrong, None, "{what}: the first byte that reads wrong");
}

async fn run(case: Case, number: usize, test: &str) {
    let dir = tempfile::tempdir().unwrap();
    let file = |name| Arc::new(LocalFile::new(dir.path().join(name)).unwrap());
    let mut info = LayerInfo::new(file("data"), Some(file("index")), VIRTUAL_SIZE);
    info.rw_layout = case.layout;
    drop(create_file_rw(info).await.unwrap());

    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", test, "--nocapture"])
        .env(CASE, number.to_string())
        .env(DIR, dir.path());
    let (_, output) = run_command(&mut child, Duration::from_secs(60)).unwrap();
    assert_eq!(
        output.status.signal(),
        Some(Signal::SIGKILL as i32),
        "{case:?}: the child was not killed: {}\n{}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let mut image = vec![0u8; IMAGE];
    let answered = fs::read_to_string(dir.path().join("answered")).unwrap();
    for line in answered.lines() {
        let fields: Vec<u64> = line.split(' ').map(|n| n.parse().unwrap()).collect();
        let [offset, len, seed] = fields[..] else {
            panic!("{case:?}: a line of the child: {line}");
        };
        let (len, seed) = (len as usize, seed as usize);
        apply(&mut image, offset, &bytes_of(len, seed));
    }
    let lengths = fs::read_to_string(dir.path().join("lengths")).unwrap();
    let (data_before, index_before) = lengths.split_once(' ').unwrap();
    let data_before: u64 = data_before.parse().unwrap();
    let index_before: u64 = index_before.parse().unwrap();
    let (data_after, index_after) = lengths_of(dir.path());

    // What is there of the last write: all of it once its record is, its first bytes
    // where they went over sectors that have a record, and else nothing.
    let (offset, len, seed) = case.last;
    let last = bytes_of(len, seed);
    match case.point {
        Point::AfterRecord => apply(&mut image, offset, &last),
        Point::InData(kept) if case.last == OVER => apply(&mut image, offset, &last[..kept]),
        _ => {}
    }
    let reopened = open(dir.path()).await;
    let got = reopened.read_at(0, IMAGE).await.unwrap();
    assert_image(&got, &image, &format!("{case:?}, after the signal"));
    assert_eq!(answered.lines().count(), ANSWERED.len(), "{case:?}");

    // The files show that the signal was raised at the point of the case.
    let sparse = case.layout == RwLayout::Sparse;
    let in_place = case.last == OVER && case.layout != RwLayout::LogStructured;
    let data_grows = match case.point {
        _ if sparse || in_place => 0,
        Point::InData(kept) => kept as u64,
        _ => len as u64,
    };
    let index_grows = match case.point {
        Point::AfterRecord => RECORD,
        Point::InRecord(kept) => kept as u64,
        Point::BeforeRecord | Point::InData(_) => 0,
    };
    assert_eq!(
        (data_after, index_after),
        (data_before + data_grows, index_before + index_grows),
        "{case:?}: the lengths of the data file and of the index file"
    );

    reopened.write_at(offset, &last).await.unwrap();
    apply(&mut image, offset, &last);
    let got = reopened.read_at(0, IMAGE).await.unwrap();
    assert_image(&got, &image, &format!("{case:?}, sent again"));
    drop(reopened);
    let got = open(dir.path()).await.read_at(0, IMAGE).await.unwrap();
    assert_image(&got, &image, &format!("{case:?}, opened after that"));
}

/// Runs the cases, each in a child of its own. In a child it runs the case that the parent
/// named.
fn each_case_is_killed(cases: &[Case]) {
    let test = std::env::var("NEXTEST_TEST_NAME")
        .ok()
        .or_else(|| std::thread::current().name().map(str::to_owned))
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    if let Ok(number) = std::env::var(CASE) {
        let dir = std::env::var_os(DIR).unwrap();
        let case = cases[number.parse::<usize>().unwrap()];
        runtime.block_on(write_until_killed(case, Path::new(&dir)));
        return;
    }
    for (number, case) in cases.iter().enumerate() {
        runtime.block_on(run(*case, number, &test));
    }
}

const EVERY_LAYOUT: [RwLayout; 3] = [
    RwLayout::LogStructured,
    RwLayout::HybridLogStructured,
    RwLayout::Sparse,
];

#[test]
fn every_answered_write_is_there_after_a_kill_before_the_record() {
    each_case_is_killed(&EVERY_LAYOUT.map(|layout| case(layout, Point::BeforeRecord, APPENDED)));
}

#[test]
fn every_answered_write_is_there_after_a_kill_before_the_answer() {
    each_case_is_killed(&EVERY_LAYOUT.map(|layout| case(layout, Point::AfterRecord, APPENDED)));
}

#[test]
fn every_answered_write_is_there_after_a_kill_inside_a_record() {
    each_case_is_killed(&EVERY_LAYOUT.map(|layout| case(layout, Point::InRecord(7), APPENDED)));
}

/// 1001 bytes end inside a sector, 1024 at the end of one.
#[test]
fn every_answered_write_is_there_after_a_kill_inside_an_appended_write() {
    let cases: Vec<Case> = EVERY_LAYOUT
        .iter()
        .flat_map(|&layout| [1001, 1024].map(|n| case(layout, Point::InData(n), APPENDED)))
        .collect();
    each_case_is_killed(&cases);
}

#[test]
fn every_answered_write_is_there_after_a_kill_inside_a_write_in_place() {
    let cases: Vec<Case> = [RwLayout::HybridLogStructured, RwLayout::Sparse]
        .iter()
        .flat_map(|&layout| [1001, 1024].map(|n| case(layout, Point::InData(n), OVER)))
        .collect();
    each_case_is_killed(&cases);
}

/// A sealed file is known by its own id: an unindexed tail with another id leaves the write
/// file open.
#[test]
fn a_kill_before_the_record_of_a_block_that_reads_as_a_trailer_leaves_the_file_open() {
    let last = (APPENDED.0, APPENDED.1, AS_TRAILER);
    each_case_is_killed(&[case(
        RwLayout::HybridLogStructured,
        Point::BeforeRecord,
        last,
    )]);
}
