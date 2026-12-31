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
    sink: Arc<Recorded>,
    sandbox: SandboxId,
    execution: SandboxActivationAttemptId,
    continuity: Uuid,
    start: Instant,
}

#[derive(Default)]
struct Recorded(Mutex<Vec<Observation>>);

impl ObservationSink for Recorded {
    fn observe(&self, observation: Observation) {
        self.0.lock().unwrap().push(observation);
    }
}

impl Node {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let sink = Arc::<Recorded>::default();
        let node = Self {
            meters: UsageMeters::at(root.path().to_owned(), sink.clone()),
            sink,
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

    fn observe(&self) {
        self.meters.observe_slot(0, 1);
    }

    /// Running seconds and whether final, for each observation so far.
    fn observed(&self) -> Vec<(u64, bool)> {
        self.sink
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|seen| (seen.counters.running_ms / 1000, seen.is_final))
            .collect()
    }

    /// The supervisor process restarted; the VM and its cgroup did not.
    fn restart_supervisor(&mut self) {
        self.meters = UsageMeters::at(self.root.path().to_owned(), self.sink.clone());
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

/// Only newly confirmed usage is reported, and the time since the last
/// confirmation is not made up.
#[test]
fn a_running_vm_is_observed_up_to_its_last_confirmation() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.report(60, VERIFIED);
    node.observe();
    node.observe();
    // The observations of the next intervals were lost: the total is not.
    node.report(300, VERIFIED);
    node.report(600, VERIFIED);
    node.observe();
    assert_eq!(node.observed(), [(60, false), (600, false)]);
}

#[test]
fn a_pause_is_observed_once_at_its_boundary() {
    let node = Node::new();
    node.report(0, VERIFIED);
    node.report(120, Transition::HaltRequested);
    node.report(121, Transition::Paused);
    node.cpu(9_000);
    node.observe();
    assert_eq!(node.observed(), [(120, false)]);

    // A resident resume continues the epoch in a new segment.
    node.report(1000, VERIFIED);
    node.report(1240, Transition::HaltRequested);
    node.meters.ended(node.sandbox);
    assert_eq!(node.observed(), [(120, false), (360, true)]);
    let seen = node.sink.0.lock().unwrap();
    assert_eq!(
        seen[0].counters.counter_epoch,
        seen[1].counters.counter_epoch
    );
    assert_eq!(seen[1].counters.segment_id, 1);
}

/// A run shorter than one interval has only its final observation.
#[test]
fn an_epoch_has_exactly_one_final() {
    type Step = fn(&Node);
    let pass: Step = Node::observe;
    let stop: Step = |node| node.meters.ended(node.sandbox);
    // The pass and the stop both find the VM gone, in either order.
    for steps in [[pass, stop], [stop, pass]] {
        for cgroup_removed in [false, true] {
            let node = Node::new();
            node.report(0, VERIFIED);
            node.cpu(5_000 + 30_000);
            node.report(20, Transition::HaltRequested);
            node.cpu(5_000 + 90_000);
            node.populated(false);
            if cgroup_removed {
                std::fs::remove_dir_all(node.cgroup()).unwrap();
            }
            for step in steps {
                step(&node);
            }
            node.meters.ended_all();
            assert_eq!(node.observed(), [(20, true)]);
            let seen = node.sink.0.lock().unwrap();
            assert_eq!(seen[0].counters.cpu_usage_usec, Some(30_000));
        }
    }
}

#[test]
fn a_vm_that_died_alone_gets_a_final_without_the_unconfirmed_time() {
    for paused in [false, true] {
        let node = Node::new();
        node.report(0, VERIFIED);
        node.report(360, VERIFIED);
        if paused {
            node.report(360, Transition::HaltRequested);
            node.report(361, Transition::Paused);
        }
        node.populated(false);
        node.observe();
        assert_eq!(node.observed().last(), Some(&(360, true)));
        assert_eq!(node.counters(), None);
    }
}

/// A crash loses the final, and what the last observation confirmed stands. The
/// new epoch starts from the surviving kernel counter instead of adding it.
#[test]
fn a_restarted_supervisor_never_counts_twice() {
    for crashed in [true, false] {
        let mut node = Node::new();
        node.report(0, VERIFIED);
        node.cpu(5_000 + 360_000);
        node.report(360, VERIFIED);
        node.observe();
        node.cpu(5_000 + 400_000);
        node.report(400, VERIFIED);
        if !crashed {
            node.meters.ended_all();
        }
        node.restart_supervisor();
        let owner = r#"{"tenant_id":null,"metadata":{"test":42}}"#;
        node.meters
            .record_with_owner(
                node.sandbox,
                node.execution,
                node.fact(420, VERIFIED),
                Some(owner.to_owned()),
            )
            .unwrap();
        node.cpu(5_000 + 450_000);
        node.report(450, Transition::HaltRequested);
        node.meters.ended(node.sandbox);

        let mut expected = vec![(360, false)];
        expected.extend((!crashed).then_some((400, true)));
        expected.push((30, true));
        assert_eq!(node.observed(), expected);
        let seen = node.sink.0.lock().unwrap();
        let last = seen.last().unwrap();
        assert_ne!(last.counters.counter_epoch, seen[0].counters.counter_epoch);
        assert_eq!(last.usage_owner_json.as_deref(), Some(owner));
        assert_eq!(seen[0].usage_owner_json, None);
        assert_eq!(last.counters.cpu_usage_usec, Some(50_000));
    }
}

/// Unknown is looked up later. A stale owner would be believed.
#[test]
fn an_owner_the_store_cleared_is_not_kept() {
    let node = Node::new();
    node.meters
        .record_with_owner(
            node.sandbox,
            node.execution,
            node.fact(0, VERIFIED),
            Some("previous".to_owned()),
        )
        .unwrap();
    node.report(60, VERIFIED);
    node.meters.ended(node.sandbox);
    assert_eq!(node.observed(), [(60, true)]);
    assert_eq!(node.sink.0.lock().unwrap()[0].usage_owner_json, None);
}

/// A restored VM is a new execution with a new cgroup.
#[test]
fn a_restore_adds_an_epoch_and_the_old_final_names_the_old_one() {
    let mut node = Node::new();
    node.report(0, VERIFIED);
    node.report(120, Transition::HaltRequested);
    let old = node.epoch();
    node.meters.ended(node.sandbox);

    node.execution = SandboxActivationAttemptId::new();
    node.cpu(0);
    node.report(1000, VERIFIED);
    node.report(1240, VERIFIED);
    node.observe();
    assert_eq!(node.observed(), [(120, true), (240, false)]);
    let seen = node.sink.0.lock().unwrap();
    assert_eq!(seen[0].counters.counter_epoch, old);
    assert_ne!(seen[1].counters.counter_epoch, old);
    assert_ne!(seen[1].execution, seen[0].execution);
}

/// Every VM belongs to exactly one slot, even when its counters change between
/// all of them.
#[test]
fn one_interval_observes_each_vm_once() {
    let node = Node::new();
    let due = node.sandbox.as_uuid().as_bytes()[15] % 60;
    for slot in 0..60 {
        node.report(slot.into(), VERIFIED);
        node.meters.observe_slot(slot, 60);
    }
    assert_eq!(node.observed(), [(due.into(), false)]);
}

#[tokio::test(start_paused = true)]
async fn the_loop_observes_within_one_interval_and_stops_at_shutdown() {
    let node = Node::new();
    node.report(0, VERIFIED);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let interval = Duration::from_secs(60);
    let run = tokio::spawn(super::super::periodic::run(
        node.meters.clone(),
        interval,
        shutdown.clone(),
    ));
    tokio::time::sleep(interval).await;
    shutdown.cancel();
    run.await.unwrap();
    assert_eq!(node.observed(), [(0, false)]);
}

/// Whatever finds the VM gone first, the last confirmed counters stand.
#[test]
fn a_vm_found_gone_adds_nothing() {
    type Step = fn(&Node);
    let find: [Step; 3] = [
        |node| node.report(90, VERIFIED),
        |node| node.report(90, Transition::HaltRequested),
        Node::observe,
    ];
    for step in find {
        for cgroup_removed in [false, true] {
            let node = Node::new();
            node.report(0, VERIFIED);
            node.cpu(5_000 + 30_000);
            node.report(60, VERIFIED);
            node.cpu(5_000 + 90_000);
            node.populated(false);
            if cgroup_removed {
                std::fs::remove_dir_all(node.cgroup()).unwrap();
            }
            step(&node);
            node.meters.ended(node.sandbox);
            assert_eq!(node.observed(), [(60, true)]);
            let seen = node.sink.0.lock().unwrap();
            assert_eq!(seen[0].counters.cpu_usage_usec, Some(30_000));
        }
    }
}

/// The epoch's last counters leave before a crash can lose them, dated when
/// they were confirmed.
#[test]
fn a_broken_epoch_is_final_at_once_and_keeps_its_own_time() {
    type Break = fn(&mut Node);
    let breaks: [Break; 3] = [
        |node| {
            node.continuity = Uuid::now_v7();
            node.report(600, Transition::HaltRequested);
        },
        |node| {
            node.report(60, Transition::HaltRequested);
            node.report(600, Transition::HaltRequested);
        },
        |node| {
            node.report(60, Transition::HaltRequested);
            node.cpu(0);
            node.report(600, Transition::Paused);
        },
    ];
    for break_epoch in breaks {
        let mut node = Node::new();
        node.report(0, VERIFIED);
        node.report(60, VERIFIED);
        let confirmed = lock(&node.meters.vm(node.sandbox).unwrap()).updated_at;
        break_epoch(&mut node);
        assert_eq!(node.observed(), [(60, true)]);
        assert_eq!(node.sink.0.lock().unwrap()[0].observed_at, confirmed);

        // Neither a pass nor the stop repeats it, and it still orders facts.
        node.observe();
        let late = node.fact(599, VERIFIED);
        assert_eq!(
            node.meters.record(node.sandbox, node.execution, late),
            Err(OutOfDate)
        );
        node.meters.ended(node.sandbox);
        assert_eq!(node.observed().len(), 1);
    }
}
