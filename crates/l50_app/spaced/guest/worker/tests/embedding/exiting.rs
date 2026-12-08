//! A worker that exits at once while a descendant holds its socket open and
//! never answers, so the transport never reports that the worker is gone.
use std::process::{Command, Stdio};

pub(super) fn run() {
    // The worker socket is inherited, so the holder keeps it open. The test
    // adopts the holder and kills it, even when it fails; the bound covers a
    // test process that dies before it can.
    #[expect(
        clippy::zombie_processes,
        reason = "The test host adopts this orphan as a subreaper and reaps it"
    )]
    Command::new("/bin/sleep")
        .arg("30")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("socket holder");
}
