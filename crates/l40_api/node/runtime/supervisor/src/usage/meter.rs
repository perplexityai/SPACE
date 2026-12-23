//! In-memory accounting for one VM. Pure: the caller supplies monotonic
//! instants and raw kernel readings, so every boundary is deterministic.
//!
//! Time counts only up to an instant at which the caller confirmed the VM
//! was running. Anything unconfirmed is left out rather than estimated.

use std::time::Instant;

use pplx_space_node_runtime_core::cgroup::AppliedLimit;
use uuid::Uuid;

#[cfg(test)]
mod tests;

const NANOS_PER_MILLI: u128 = 1_000_000;

/// What the VM's own cgroup said when the VM was verified ready. `None` means
/// the value could not be read, never zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Baseline {
    pub cpu_usage_usec: Option<u64>,
    pub vcpu: Option<u32>,
    pub guest_memory_mib: Option<u32>,
}

/// Totals since the epoch began. `None` means unknown, not zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counters {
    pub counter_epoch: Uuid,
    pub segment_id: u32,
    pub cpu_usage_usec: Option<u64>,
    pub allocated_vcpu_ms: Option<u64>,
    pub allocated_memory_mib_ms: Option<u64>,
    /// Cross-check for the other counters.
    pub running_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Running,
    /// A pause or stop was requested and its outcome is not known. Nothing
    /// accrues until it is.
    Held,
    Paused,
    Closed,
}

/// The kernel counter went backwards, so it no longer belongs to this VM.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("VM CPU counter went from {previous} to {current} usec")]
pub struct CounterRegressed {
    pub previous: u64,
    pub current: u64,
}

#[derive(Debug, Clone, Copy)]
struct Rates {
    vcpu: Option<u32>,
    guest_memory_mib: Option<u32>,
}

/// Time integrals. An interval at an unknown rate makes that cumulative total
/// unknown for the rest of the epoch.
#[derive(Debug, Clone, Copy)]
struct Accrued {
    running_nanos: u128,
    vcpu_nanos: Option<u128>,
    memory_mib_nanos: Option<u128>,
}

impl Accrued {
    const ZERO: Self = Self {
        running_nanos: 0,
        vcpu_nanos: Some(0),
        memory_mib_nanos: Some(0),
    };

    fn add(&mut self, nanos: u128, rates: Rates) {
        if nanos == 0 {
            return;
        }
        let integrate = |total: Option<u128>, rate: Option<u32>| {
            total
                .zip(rate)
                .map(|(total, rate)| total + nanos * u128::from(rate))
        };
        self.running_nanos += nanos;
        self.vcpu_nanos = integrate(self.vcpu_nanos, rates.vcpu);
        self.memory_mib_nanos = integrate(self.memory_mib_nanos, rates.guest_memory_mib);
    }
}

/// Deltas of the raw `cpu.stat` counter over running time.
#[derive(Debug, Clone, Copy)]
struct CpuUsage {
    total: u64,
    /// The reading `total` is current to. `None` when a segment has no
    /// baseline, which leaves the epoch's CPU total unknown for good.
    previous: Option<u64>,
    /// The latest read failed. A later reading in the same segment recovers
    /// the whole delta.
    stale: bool,
}

impl CpuUsage {
    fn new(baseline: Option<u64>) -> Self {
        Self {
            total: 0,
            previous: baseline,
            stale: false,
        }
    }

    fn check(&self, current: Option<u64>) -> Result<(), CounterRegressed> {
        match (self.previous, current) {
            (Some(previous), Some(current)) if current < previous => {
                Err(CounterRegressed { previous, current })
            }
            _ => Ok(()),
        }
    }

    /// Call after `check`.
    fn read(&mut self, current: Option<u64>) {
        self.stale = current.is_none();
        if let (Some(previous), Some(current)) = (self.previous, current) {
            self.total += current.saturating_sub(previous);
            self.previous = Some(current);
        }
    }

    /// Skip what the VM used while paused and being resumed.
    fn rebase(&mut self, baseline: Option<u64>) {
        let known = self.previous.is_some() && !self.stale;
        self.previous = baseline.filter(|_| known);
        self.stale = false;
    }

    fn known_total(&self) -> Option<u64> {
        (self.previous.is_some() && !self.stale).then_some(self.total)
    }
}

/// Cumulative usage of one VM from verified readiness to teardown.
///
/// The epoch names one unbroken run of the counters and the segment one
/// running stretch within it. Only a resident resume advances the segment.
/// A restored or replaced VM, or a restarted collector, needs a new `Meter`.
#[derive(Debug, Clone)]
pub struct Meter {
    epoch: Uuid,
    segment: u32,
    phase: Phase,
    rates: Rates,
    /// Up to the last instant the VM was confirmed running.
    confirmed: Accrued,
    /// `confirmed` plus time up to `accrued_through` that is not confirmed
    /// yet, kept because a rate can change in between. The next confirmation
    /// adopts it; a confirmed pause or a lost VM discards it.
    provisional: Accrued,
    accrued_through: Instant,
    cpu: CpuUsage,
}

impl Meter {
    /// Start at verified readiness. `epoch` must be a fresh UUID.
    pub fn start(epoch: Uuid, at: Instant, baseline: Baseline) -> Self {
        Self {
            epoch,
            segment: 0,
            phase: Phase::Running,
            rates: Rates {
                vcpu: baseline.vcpu,
                guest_memory_mib: baseline.guest_memory_mib,
            },
            confirmed: Accrued::ZERO,
            provisional: Accrued::ZERO,
            accrued_through: at,
            cpu: CpuUsage::new(baseline.cpu_usage_usec),
        }
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "observations, the first reader, are added separately"
        )
    )]
    pub fn counters(&self) -> Counters {
        Counters {
            counter_epoch: self.epoch,
            segment_id: self.segment,
            cpu_usage_usec: self.cpu.known_total(),
            allocated_vcpu_ms: self.confirmed.vcpu_nanos.map(whole_millis),
            allocated_memory_mib_ms: self.confirmed.memory_mib_nanos.map(whole_millis),
            running_ms: whole_millis(self.confirmed.running_nanos),
        }
    }

    /// The VM was confirmed running at `at`. No effect unless `Running`, or when
    /// `at` precedes a limit change, whose time it cannot vouch for.
    pub fn confirm_running(
        &mut self,
        at: Instant,
        cpu_usage_usec: Option<u64>,
    ) -> Result<(), CounterRegressed> {
        if self.phase == Phase::Running && at >= self.accrued_through {
            self.cpu.check(cpu_usage_usec)?;
            self.advance(at);
            self.confirmed = self.provisional;
            self.cpu.read(cpu_usage_usec);
        }
        Ok(())
    }

    /// Record one limit write that succeeded at `at`. Time before it belongs
    /// to the old rate and the other resource keeps its rate. Report only
    /// writes that landed. A write does not show the VM was running, so the
    /// time before it still needs a confirmation.
    pub fn limit_applied(&mut self, at: Instant, limit: AppliedLimit) {
        if matches!(self.phase, Phase::Running | Phase::Held) {
            self.advance(at);
        }
        match limit {
            AppliedLimit::Vcpu(vcpu) => self.rates.vcpu = Some(vcpu),
            AppliedLimit::GuestMemoryMib(mib) => self.rates.guest_memory_mib = mib,
        }
    }

    /// Stop accruing before a pause or stop whose outcome is still unknown.
    pub fn hold(
        &mut self,
        at: Instant,
        cpu_usage_usec: Option<u64>,
    ) -> Result<(), CounterRegressed> {
        self.confirm_running(at, cpu_usage_usec)?;
        if self.phase == Phase::Running {
            self.phase = Phase::Held;
        }
        Ok(())
    }

    /// The held pause did not happen and the VM ran throughout. The next
    /// confirmation accrues the held stretch.
    pub fn release(&mut self) {
        if self.phase == Phase::Held {
            self.phase = Phase::Running;
        }
    }

    /// The VM was confirmed paused. It stopped at an unknown instant after the
    /// last confirmation, so that stretch is left out; the CPU it used is not.
    pub fn paused(&mut self, cpu_usage_usec: Option<u64>) -> Result<(), CounterRegressed> {
        if matches!(self.phase, Phase::Running | Phase::Held) {
            self.cpu.check(cpu_usage_usec)?;
            self.cpu.read(cpu_usage_usec);
            self.provisional = self.confirmed;
            self.phase = Phase::Paused;
        }
        Ok(())
    }

    /// The same resident VM was verified ready again after a confirmed pause.
    /// Returns whether a new segment began; a repeat changes nothing.
    pub fn resumed(
        &mut self,
        at: Instant,
        cpu_usage_usec: Option<u64>,
    ) -> Result<bool, CounterRegressed> {
        if self.phase != Phase::Paused {
            return Ok(false);
        }
        self.cpu.check(cpu_usage_usec)?;
        self.cpu.rebase(cpu_usage_usec);
        self.segment += 1;
        self.phase = Phase::Running;
        self.accrued_through = self.accrued_through.max(at);
        Ok(true)
    }

    /// The VM is gone and when it stopped is unknown. CPU it had used is still
    /// evidence; running time after the last confirmation is not.
    pub fn vm_lost(&mut self, cpu_usage_usec: Option<u64>) {
        if matches!(self.phase, Phase::Running | Phase::Held)
            && self.cpu.check(cpu_usage_usec).is_ok()
        {
            self.cpu.read(cpu_usage_usec);
        }
        self.close();
    }

    /// No more usage can be added, and anything unconfirmed is left out.
    pub fn close(&mut self) {
        self.phase = Phase::Closed;
    }

    fn advance(&mut self, at: Instant) {
        let nanos = at
            .saturating_duration_since(self.accrued_through)
            .as_nanos();
        self.provisional.add(nanos, self.rates);
        self.accrued_through = self.accrued_through.max(at);
    }
}

fn whole_millis(nanos: u128) -> u64 {
    u64::try_from(nanos / NANOS_PER_MILLI).unwrap_or(u64::MAX)
}
