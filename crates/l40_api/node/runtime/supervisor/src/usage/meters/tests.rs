use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::time::Duration;

use super::super::meter::Counters;
use super::*;

const LIMITS: MemoryAllocation = MemoryAllocation {
    guest_mib: 1024,
    cgroup_mib: 1152,
};
const VERIFIED: Transition = Transition::VerifiedRunning {
    memory: Some(LIMITS),
};

/// A synthetic cgroup tree with one VM in it.
struct Node {
    root: tempfile::TempDir,
    meters: UsageMeters,
    sandbox: SandboxId,
    execution: SandboxActivationAttemptId,
    continuity: Uuid,
    start: Instant,
}

impl Node {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let node = Self {
            meters: UsageMeters::at(root.path().to_owned()),
            root,
            sandbox: SandboxId::new(),
            execution: SandboxActivationAttemptId::new(),
            continuity: Uuid::now_v7(),
            start: Instant::now(),
        };
        std::fs::create_dir(node.cgroup()).unwrap();
        node.write("cpu.max", "200000 100000");
        node.write("memory.max", &(1152_u64 << 20).to_string());
        node.populated(true);
        node.cpu(5_000);
        node
    }

    fn cgroup(&self) -> PathBuf {
        self.root.path().join(self.sandbox.to_string())
    }

    fn write(&self, file: &str, content: &str) {
        std::fs::write(self.cgroup().join(file), content).unwrap();
    }

    fn populated(&self, populated: bool) {
        self.write(
            "cgroup.events",
            &format!("populated {}\n", u8::from(populated)),
        );
    }

    fn cpu(&self, usage_usec: u64) {
        self.write("cpu.stat", &format!("usage_usec {usage_usec}\n"));
    }

    fn at(&self, seconds: u64) -> Instant {
        self.start + Duration::from_secs(seconds)
    }

    fn fact(&self, seconds: u64, transition: Transition) -> Fact {
        Fact {
            transition,
            at: self.at(seconds),
            continuity: self.continuity,
        }
    }

    fn resize(&self, seconds: u64, limit: AppliedLimit) {
        self.meters
            .resizing(self.sandbox, self.execution, |record| {
                record(self.at(seconds), limit);
            });
    }

    fn report(&self, seconds: u64, transition: Transition) {
        self.meters
            .record(self.sandbox, self.execution, self.fact(seconds, transition))
            .unwrap();
    }

    fn counters(&self) -> Option<Counters> {
        self.meters
            .vm(self.sandbox)
            .map(|metered| lock(&metered).meter.counters())
    }

    fn running_seconds(&self) -> u64 {
        self.counters().unwrap().running_ms / 1000
    }

    fn epoch(&self) -> Uuid {
        self.counters().unwrap().counter_epoch
    }
}

#[test]
fn a_verified_vm_is_charged_from_its_own_cgroup() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.cpu(35_000);
    node.report(60, VERIFIED);

    let counters = node.counters().unwrap();
    assert_eq!(counters.cpu_usage_usec, Some(30_000));
    assert_eq!(counters.allocated_vcpu_ms, Some(120_000));
    assert_eq!(counters.allocated_memory_mib_ms, Some(1024 * 60_000));
    assert_eq!(counters.running_ms, 60_000);
}

#[test]
fn unmatched_guest_memory_is_unknown_and_not_zero() {
    let node = Node::new();
    node.write("memory.max", &(2048_u64 << 20).to_string());
    node.report(0, VERIFIED);
    node.report(60, VERIFIED);

    let counters = node.counters().unwrap();
    assert_eq!(counters.allocated_memory_mib_ms, None);
    assert_eq!(counters.running_ms, 60_000);
}

#[test]
fn a_vm_that_is_not_there_is_never_metered() {
    let node = Node::new();
    node.populated(false);
    node.report(0, VERIFIED);
    assert_eq!(node.counters(), None);

    std::fs::remove_dir_all(node.cgroup()).unwrap();
    node.report(1, VERIFIED);
    assert_eq!(node.counters(), None);
}

#[test]
fn a_partial_resize_changes_only_the_limit_that_landed() {
    let node = Node::new();
    node.report(0, VERIFIED);
    let result: Result<(), &str> = node
        .meters
        .resizing(node.sandbox, node.execution, |record| {
            record(node.at(60), AppliedLimit::Vcpu(4));
            Err("memory.max rejected")
        });
    result.unwrap_err();
    node.report(120, VERIFIED);

    let counters = node.counters().unwrap();
    assert_eq!(counters.allocated_vcpu_ms, Some(120_000 + 240_000));
    assert_eq!(counters.allocated_memory_mib_ms, Some(1024 * 120_000));
}

#[test]
fn a_resident_pause_and_resume_keep_the_epoch_and_skip_the_pause() {
    let node = Node::new();
    node.report(0, VERIFIED);
    let epoch = node.epoch();
    node.report(60, Transition::HaltRequested);
    node.report(61, Transition::Paused);
    node.report(3600, VERIFIED);
    node.report(3660, VERIFIED);

    let counters = node.counters().unwrap();
    assert_eq!((counters.counter_epoch, counters.segment_id), (epoch, 1));
    assert_eq!(counters.running_ms, 120_000);
}

#[test]
fn a_vm_that_is_gone_when_its_pause_is_reported_keeps_its_last_counters() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.report(60, Transition::HaltRequested);
    let before = node.counters();
    node.populated(false);
    node.cpu(95_000);
    node.report(61, Transition::Paused);
    assert_eq!(node.counters(), before);

    node.populated(true);
    node.report(90, VERIFIED);
    assert_ne!(node.epoch(), before.unwrap().counter_epoch);
}

#[test]
fn a_failed_pause_counts_the_time_the_vm_kept_running() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.report(60, Transition::HaltRequested);
    node.report(70, Transition::PauseFailed);

    assert_eq!(node.running_seconds(), 70);
    assert_eq!(node.counters().unwrap().segment_id, 0);
}

#[test]
fn a_pause_with_no_reported_outcome_starts_a_new_epoch() {
    for retried in [false, true] {
        let node = Node::new();
        node.report(0, VERIFIED);
        let epoch = node.epoch();
        node.report(60, Transition::HaltRequested);
        if retried {
            node.report(90, Transition::HaltRequested);
            node.report(91, Transition::PauseFailed);
            assert_eq!(
                node.running_seconds(),
                60,
                "the unknown stretch is left out"
            );
        }
        node.report(120, VERIFIED);

        assert_ne!(node.epoch(), epoch);
        assert_eq!(node.running_seconds(), 0);
    }
}

/// Node-manager changes the continuity when a report may have been lost, such
/// as both reports of a pause, so nothing since the last fact is counted.
#[test]
fn a_changed_continuity_never_counts_the_gap() {
    for (transition, new_epoch) in [
        (VERIFIED, true),
        (Transition::HaltRequested, false),
        (Transition::Paused, false),
        (Transition::PauseFailed, false),
    ] {
        let mut node = Node::new();
        node.report(0, VERIFIED);
        node.report(10, VERIFIED);
        let epoch = node.epoch();
        node.continuity = Uuid::now_v7();
        node.report(40, transition);
        if new_epoch {
            assert_ne!(node.epoch(), epoch);
            assert_eq!(node.running_seconds(), 0);
        } else {
            assert_eq!(node.running_seconds(), 10);
        }
        node.report(50, VERIFIED);
        assert_ne!(node.epoch(), epoch);
    }
}

/// A running report overtaken by a stop's must not start an epoch over time
/// that the stop already confirmed, whatever its continuity.
#[test]
fn an_overtaken_or_abandoned_report_is_refused() {
    for new_continuity in [false, true] {
        let mut node = Node::new();
        node.report(0, VERIFIED);
        let epoch = node.epoch();
        node.report(60, Transition::HaltRequested);
        if new_continuity {
            node.continuity = Uuid::now_v7();
        }
        let late = node.fact(50, VERIFIED);
        assert_eq!(
            node.meters.record(node.sandbox, node.execution, late),
            Err(OutOfDate)
        );
        assert_eq!(node.epoch(), epoch);
        assert_eq!(node.running_seconds(), 60);
    }

    // The sender no longer waits for it, so a pause may have begun.
    let node = Node::new();
    let mut abandoned = node.fact(0, VERIFIED);
    abandoned.at = Instant::now().checked_sub(MAX_AGE * 2).unwrap();
    assert_eq!(
        node.meters.record(node.sandbox, node.execution, abandoned),
        Err(OutOfDate)
    );
    assert_eq!(node.counters(), None);
}

#[test]
fn a_report_older_than_a_resize_confirms_nothing() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.resize(90, AppliedLimit::Vcpu(4));
    node.report(70, Transition::HaltRequested);
    assert_eq!(node.running_seconds(), 0);
}

/// A populated cgroup does not show that the vCPUs run.
#[test]
fn a_resize_or_an_unannounced_stop_confirms_nothing() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.resize(30, AppliedLimit::Vcpu(4));
    assert_eq!(node.running_seconds(), 0);
    node.meters.ended(node.sandbox);
    assert_eq!(node.counters(), None);
}

#[test]
fn unreadable_occupancy_keeps_only_an_unbroken_epoch() {
    for broken in [false, true] {
        let mut node = Node::new();
        node.report(0, VERIFIED);
        let epoch = node.epoch();
        node.write("cgroup.events", "unreadable");
        if broken {
            node.continuity = Uuid::now_v7();
        }
        node.report(30, VERIFIED);
        node.populated(true);
        node.report(60, VERIFIED);

        assert_eq!(node.epoch() != epoch, broken);
        assert_eq!(node.running_seconds(), if broken { 0 } else { 60 });
    }
}

#[test]
fn a_restarted_kernel_counter_starts_a_new_epoch() {
    let node = Node::new();
    node.report(0, VERIFIED);
    let epoch = node.epoch();
    node.cpu(10);
    node.report(60, VERIFIED);
    node.cpu(25);
    node.report(120, VERIFIED);

    let counters = node.counters().unwrap();
    assert_ne!(counters.counter_epoch, epoch);
    assert_eq!(counters.cpu_usage_usec, Some(15));
    assert_eq!(counters.running_ms, 60_000);
}

#[test]
fn a_stop_counts_up_to_its_request_and_a_failed_stop_does_not_continue() {
    let node = Node::new();
    node.report(0, VERIFIED);
    let epoch = node.epoch();
    node.report(60, Transition::HaltRequested);
    node.report(90, Transition::HaltRequested);
    assert_eq!(node.running_seconds(), 60);

    // The VM survived the failed stop.
    node.report(100, VERIFIED);
    assert_ne!(node.epoch(), epoch);
    assert_eq!(node.running_seconds(), 0);
}

#[test]
fn a_replaced_execution_never_adds_to_the_old_counters() {
    let mut node = Node::new();
    node.report(0, VERIFIED);
    let (old, epoch) = (node.execution, node.epoch());
    node.execution = SandboxActivationAttemptId::new();
    node.report(60, VERIFIED);
    assert_ne!(node.epoch(), epoch);

    node.meters
        .record(node.sandbox, old, node.fact(90, Transition::HaltRequested))
        .unwrap();
    node.report(120, VERIFIED);
    assert_eq!(node.running_seconds(), 60);
}

/// Applies a report whose `cpu.stat` read ends only after it expired. `None`
/// when it was refused before that read.
fn expire_during_read(node: &Node, late: Fact) -> Option<Result<(), OutOfDate>> {
    let stat = node.cgroup().join("cpu.stat");
    std::fs::remove_file(&stat).unwrap();
    nix::unistd::mkfifo(&stat, nix::sys::stat::Mode::S_IRWXU).unwrap();
    std::thread::scope(|scope| {
        let record = scope.spawn(|| node.meters.record(node.sandbox, node.execution, late));
        // Without O_NONBLOCK this would wait forever for a read that never comes.
        let mut pipe = loop {
            let opened = std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&stat);
            match opened {
                Ok(pipe) => break pipe,
                Err(_) if record.is_finished() => return None,
                Err(error) => assert_eq!(error.raw_os_error(), Some(libc::ENXIO)),
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        while late.at.elapsed() <= MAX_AGE {
            std::thread::sleep(Duration::from_millis(10));
        }
        pipe.write_all(b"usage_usec 9000\n").unwrap();
        drop(pipe);
        Some(record.join().unwrap())
    })
}

#[test]
fn a_report_that_expires_during_the_kernel_read_changes_nothing() {
    for metered in [false, true] {
        // A stalled machine can expire the report before the read; try again.
        let (node, before, result) = (0..3)
            .find_map(|_| {
                let mut node = Node::new();
                node.start = Instant::now().checked_sub(MAX_AGE / 2).unwrap();
                if metered {
                    let first = node.fact(0, VERIFIED);
                    node.meters
                        .record(node.sandbox, node.execution, first)
                        .ok()?;
                }
                let before = node.counters();
                let mut late = node.fact(0, VERIFIED);
                late.at += Duration::from_millis(100);
                expire_during_read(&node, late).map(|result| (node, before, result))
            })
            .expect("the report never reached the cpu.stat read");
        assert_eq!(result, Err(OutOfDate));
        assert_eq!(node.counters(), before);
    }
}
