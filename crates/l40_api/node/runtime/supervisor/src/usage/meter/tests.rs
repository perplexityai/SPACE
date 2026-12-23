use std::time::Duration;

use super::*;

const EPOCH: Uuid = Uuid::from_u128(1);

/// A VM with a controlled clock and CPU counter. The raw counter starts well
/// above zero, as a warm or restored VM's does.
struct Vm {
    now: Instant,
    raw_cpu: u64,
    meter: Meter,
}

impl Vm {
    fn ready(vcpu: u32, memory_mib: u32) -> Self {
        let now = Instant::now();
        let raw_cpu = 7_000_000;
        let baseline = Baseline {
            cpu_usage_usec: Some(raw_cpu),
            vcpu: Some(vcpu),
            guest_memory_mib: Some(memory_mib),
        };
        Self {
            now,
            raw_cpu,
            meter: Meter::start(EPOCH, now, baseline),
        }
    }

    fn pass(&mut self, secs: u64, cpu_usec: u64) {
        self.now += Duration::from_secs(secs);
        self.raw_cpu += cpu_usec;
    }

    fn totals(&mut self) -> Counters {
        self.meter
            .confirm_running(self.now, Some(self.raw_cpu))
            .unwrap();
        self.meter.counters()
    }

    fn pause(&mut self) {
        self.meter.hold(self.now, Some(self.raw_cpu)).unwrap();
        self.meter.paused(Some(self.raw_cpu)).unwrap();
    }
}

fn counters(segment: u32, cpu: u64, vcpu_ms: u64, mib_ms: u64, running_ms: u64) -> Counters {
    Counters {
        counter_epoch: EPOCH,
        segment_id: segment,
        cpu_usage_usec: Some(cpu),
        allocated_vcpu_ms: Some(vcpu_ms),
        allocated_memory_mib_ms: Some(mib_ms),
        running_ms,
    }
}

#[test]
fn resizes_charge_each_interval_at_its_own_rate() {
    let mut vm = Vm::ready(4, 1024);
    vm.pass(60, 10);
    vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(2));
    vm.pass(120, 20);
    vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(3));
    vm.pass(120, 30);
    let expected = counters(0, 60, 840_000, 1024 * 300_000, 300_000);
    assert_eq!(vm.totals(), expected);
    // Observing again at the same instant adds nothing.
    assert_eq!(vm.totals(), expected);
}

#[test]
fn a_partly_applied_resize_changes_only_the_limit_that_landed() {
    let mut vm = Vm::ready(2, 1024);
    vm.pass(10, 0);
    vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(4));
    // The memory write failed, so nothing reports it.
    vm.pass(10, 0);
    assert_eq!(vm.totals(), counters(0, 0, 60_000, 1024 * 20_000, 20_000));
    vm.meter
        .limit_applied(vm.now, AppliedLimit::GuestMemoryMib(Some(2048)));
    vm.pass(10, 0);
    assert_eq!(
        vm.totals(),
        counters(0, 0, 100_000, 1024 * 20_000 + 2048 * 10_000, 30_000)
    );
}

#[test]
fn frequent_observations_do_not_lose_fractions_of_a_millisecond() {
    let mut vm = Vm::ready(3, 1);
    for _ in 0..1_000 {
        vm.now += Duration::from_micros(1_500);
        vm.totals();
    }
    assert_eq!(vm.totals(), counters(0, 0, 4_500, 1_500, 1_500));
}

#[test]
fn a_failed_pause_keeps_the_whole_run() {
    let mut vm = Vm::ready(2, 512);
    vm.pass(10, 100);
    vm.meter.hold(vm.now, Some(vm.raw_cpu)).unwrap();
    vm.pass(5, 50);
    // Unresolved: reports stay at the last confirmed instant.
    assert_eq!(vm.totals(), counters(0, 100, 20_000, 5_120_000, 10_000));
    vm.meter.release();
    vm.pass(5, 50);
    assert_eq!(vm.totals(), counters(0, 200, 40_000, 10_240_000, 20_000));
}

#[test]
fn a_resize_during_a_failed_pause_splits_the_held_stretch() {
    let mut vm = Vm::ready(2, 512);
    vm.pass(10, 0);
    vm.meter.hold(vm.now, Some(vm.raw_cpu)).unwrap();
    vm.pass(5, 0);
    vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(8));
    vm.meter.release();
    vm.pass(1, 0);
    assert_eq!(vm.totals(), counters(0, 0, 38_000, 512 * 16_000, 16_000));
}

#[test]
fn a_resident_resume_continues_totals_and_skips_paused_work() {
    let mut vm = Vm::ready(1, 100);
    vm.pass(120, 120_000_000);
    vm.pause();
    let paused = vm.meter.counters();
    vm.pass(600, 9_000);
    assert_eq!(vm.totals(), paused);
    // A repeated pause and a resize while paused charge nothing either.
    vm.pause();
    vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(2));
    assert_eq!(vm.meter.counters(), paused);

    assert_eq!(vm.meter.resumed(vm.now, Some(vm.raw_cpu)), Ok(true));
    vm.pass(60, 60_000_000);
    assert_eq!(vm.meter.resumed(vm.now, Some(vm.raw_cpu)), Ok(false));
    assert_eq!(
        vm.totals(),
        counters(1, 180_000_000, 240_000, 18_000_000, 180_000)
    );
}

#[test]
fn a_slow_pause_charges_only_up_to_the_last_confirmed_instant() {
    let mut vm = Vm::ready(1, 100);
    vm.pass(10, 10);
    vm.meter.hold(vm.now, Some(vm.raw_cpu)).unwrap();
    vm.pass(3, 1);
    vm.meter.paused(Some(vm.raw_cpu)).unwrap();
    let expected = counters(0, 11, 10_000, 1_000_000, 10_000);
    assert_eq!(vm.meter.counters(), expected);
}

#[test]
fn a_new_meter_never_reports_the_surviving_raw_total() {
    // A restored VM, a replacement worker and a restarted collector all begin
    // again from the counter's current value.
    let mut old = Vm::ready(1, 100);
    old.pass(120, 120_000_000);
    old.totals();
    let epoch = Uuid::from_u128(2);
    let baseline = Baseline {
        cpu_usage_usec: Some(old.raw_cpu),
        vcpu: Some(2),
        guest_memory_mib: Some(200),
    };
    let mut meter = Meter::start(epoch, old.now, baseline);
    meter
        .confirm_running(old.now + Duration::from_secs(10), Some(old.raw_cpu + 5))
        .unwrap();
    assert_eq!(
        meter.counters(),
        Counters {
            counter_epoch: epoch,
            ..counters(0, 5, 20_000, 2_000_000, 10_000)
        }
    );
}

#[test]
fn a_missed_cpu_read_is_unknown_then_recovered() {
    let mut vm = Vm::ready(1, 100);
    vm.pass(10, 10);
    vm.meter.confirm_running(vm.now, None).unwrap();
    let missed = Counters {
        cpu_usage_usec: None,
        ..counters(0, 0, 10_000, 1_000_000, 10_000)
    };
    assert_eq!(vm.meter.counters(), missed);
    vm.pass(10, 10);
    assert_eq!(vm.totals(), counters(0, 20, 20_000, 2_000_000, 20_000));
}

#[test]
fn cpu_that_can_no_longer_be_measured_stays_unknown() {
    // No reading at readiness, then none at a pause: either leaves a hole no
    // later reading can fill. Memory is unaffected.
    let now = Instant::now();
    let baseline = Baseline {
        cpu_usage_usec: None,
        vcpu: Some(1),
        guest_memory_mib: Some(100),
    };
    let mut no_baseline = Meter::start(EPOCH, now, baseline);
    let later = now + Duration::from_secs(10);
    no_baseline.confirm_running(later, Some(500)).unwrap();
    assert_eq!(no_baseline.counters().cpu_usage_usec, None);
    assert_eq!(
        no_baseline.counters().allocated_memory_mib_ms,
        Some(1_000_000)
    );

    let mut vm = Vm::ready(1, 100);
    vm.pass(10, 10);
    vm.meter.hold(vm.now, None).unwrap();
    vm.meter.paused(None).unwrap();
    vm.meter.resumed(vm.now, Some(vm.raw_cpu)).unwrap();
    vm.pass(10, 10);
    assert_eq!(vm.totals().cpu_usage_usec, None);
    assert_eq!(vm.totals().allocated_memory_mib_ms, Some(2_000_000));
}

#[test]
fn an_unknown_allocation_does_not_hide_the_confirmed_total() {
    let mut vm = Vm::ready(1, 100);
    vm.pass(10, 0);
    vm.meter
        .limit_applied(vm.now, AppliedLimit::GuestMemoryMib(None));
    assert_eq!(vm.totals().allocated_memory_mib_ms, Some(1_000_000));
    vm.pass(10, 0);
    let unknown = Counters {
        allocated_memory_mib_ms: None,
        ..counters(0, 0, 20_000, 0, 20_000)
    };
    assert_eq!(vm.totals(), unknown);
    // A known size later cannot restore the missing interval.
    vm.meter
        .limit_applied(vm.now, AppliedLimit::GuestMemoryMib(Some(100)));
    vm.pass(10, 0);
    assert_eq!(vm.totals().allocated_memory_mib_ms, None);
}

#[test]
fn a_lost_vm_keeps_its_cpu_but_not_unconfirmed_time() {
    let mut vm = Vm::ready(1, 100);
    vm.pass(10, 10);
    vm.totals();
    vm.pass(300, 40);
    vm.meter.vm_lost(Some(vm.raw_cpu));
    let last = counters(0, 50, 10_000, 1_000_000, 10_000);
    assert_eq!(vm.meter.counters(), last);
    // Nothing reopens a closed meter.
    vm.pass(10, 10);
    vm.pause();
    vm.meter.release();
    assert_eq!(vm.meter.resumed(vm.now, Some(vm.raw_cpu)), Ok(false));
    assert_eq!(vm.totals(), last);
}

#[test]
fn a_counter_that_went_backwards_is_refused_without_accruing() {
    let mut vm = Vm::ready(1, 100);
    vm.pass(10, 10);
    let before = vm.totals();
    vm.pass(10, 0);
    assert_eq!(
        vm.meter.confirm_running(vm.now, Some(3)),
        Err(CounterRegressed {
            previous: vm.raw_cpu,
            current: 3
        })
    );
    vm.meter.vm_lost(Some(3));
    assert_eq!(vm.meter.counters(), before);

    // Nor can a resumed segment adopt a counter that restarted while paused.
    let mut paused = Vm::ready(1, 100);
    paused.pause();
    paused
        .meter
        .resumed(paused.now, Some(3))
        .expect_err("a restarted counter cannot continue the epoch");
    assert_eq!(paused.meter.phase(), Phase::Paused);
}

#[test]
fn a_resize_alone_does_not_confirm_the_vm_was_running() {
    // The write can land on a cgroup its VM has already left, or during a
    // pause that then succeeds.
    for lost in [true, false] {
        let mut vm = Vm::ready(2, 100);
        vm.pass(10, 0);
        let confirmed = vm.totals();
        if !lost {
            vm.meter.hold(vm.now, Some(vm.raw_cpu)).unwrap();
        }
        vm.pass(10, 0);
        vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(4));
        assert_eq!(vm.meter.counters(), confirmed);
        if lost {
            vm.meter.vm_lost(Some(vm.raw_cpu));
            assert_eq!(vm.meter.counters(), confirmed);
        } else {
            vm.meter.paused(Some(vm.raw_cpu)).unwrap();
            vm.meter.resumed(vm.now, Some(vm.raw_cpu)).unwrap();
            vm.pass(1, 0);
            assert_eq!(vm.totals(), counters(1, 0, 24_000, 1_100_000, 11_000));
        }
    }
}

/// A confirmation can be stamped before a limit write and applied after it. It
/// says nothing about the time between the two.
#[test]
fn a_confirmation_from_before_a_resize_leaves_the_time_up_to_it_unconfirmed() {
    let mut vm = Vm::ready(1, 100);
    let start = vm.now;
    vm.pass(20, 50);
    vm.meter.limit_applied(vm.now, AppliedLimit::Vcpu(2));
    vm.meter
        .confirm_running(start + Duration::from_secs(10), Some(vm.raw_cpu))
        .unwrap();
    assert_eq!(vm.meter.counters(), counters(0, 0, 0, 0, 0));

    // The next one in order recovers it, each stretch at its own rate.
    vm.pass(10, 0);
    assert_eq!(vm.totals(), counters(0, 50, 40_000, 100 * 30_000, 30_000));
}
