//! One [`Meter`] per VM on this node, fed from the VM's own cgroup.
//!
//! A populated cgroup shows that the VM's process exists, not that its vCPUs
//! run: a paused VM looks the same. Only node-manager, which performs every
//! pause, knows the VM ran throughout, so running time is confirmed only
//! between two of its facts with the same continuity.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use dashmap::DashMap;
use jiff::Timestamp;
use pplx_space_node_runtime_core::cgroup::{AppliedLimit, MemoryAllocation, applied_resources};
use pplx_space_node_runtime_core::cgroup_paths::{CGROUP_BASE, jailer_cgroup_path_in};
use pplx_space_node_runtime_core::usage_report::MAX_AGE;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use uuid::Uuid;

use super::meter::{Baseline, CounterRegressed, Counters, Meter, Phase};
use super::observation::{LogSink, Observation, ObservationSink};

#[cfg(test)]
mod tests;

/// A lifecycle fact from node-manager, which serializes it with pause, resume
/// and limit changes of the same VM.
#[derive(Clone, Copy)]
pub(crate) struct Fact {
    pub(crate) transition: Transition,
    /// When it held.
    pub(crate) at: Instant,
    /// Unchanged while node-manager knows no fact about this VM went missing.
    pub(crate) continuity: Uuid,
}

#[derive(Clone, Copy)]
pub(crate) enum Transition {
    VerifiedRunning {
        memory: Option<MemoryAllocation>,
    },
    /// A pause or stop is about to be attempted.
    HaltRequested,
    Paused,
    PauseFailed,
}

impl Fact {
    /// Fails once the sender has stopped waiting. Check before applying what
    /// the kernel said, since reading it can take that long.
    fn still_awaited(&self) -> Result<(), OutOfDate> {
        if self.at.elapsed() > MAX_AGE {
            return Err(OutOfDate);
        }
        Ok(())
    }
}

/// The sender must treat the fact as lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the usage report arrived too late or out of order")]
pub(crate) struct OutOfDate;

struct Metered {
    usage_owner_json: Option<String>,
    execution: SandboxActivationAttemptId,
    /// When the latest applied fact held.
    last_fact: Instant,
    continuity: Uuid,
    meter: Meter,
    /// When `meter` was last brought up to date.
    updated_at: Timestamp,
    observed: Option<Counters>,
    /// The final was sent. The closed meter stays until the VM is gone or a new
    /// epoch starts, to refuse facts older than its last.
    finished: bool,
}

/// What the VM's cgroup says now.
struct Reading {
    /// `None` when occupancy could not be read.
    populated: Option<bool>,
    cpu_usage_usec: Option<u64>,
}

#[derive(Clone)]
pub(crate) struct UsageMeters {
    vms: Arc<DashMap<SandboxId, Arc<Mutex<Metered>>>>,
    cgroup_base: Arc<Path>,
    sink: Arc<dyn ObservationSink>,
}

impl Default for UsageMeters {
    fn default() -> Self {
        Self::at(PathBuf::from(CGROUP_BASE), Arc::new(LogSink))
    }
}

impl UsageMeters {
    pub(crate) fn at(cgroup_base: PathBuf, sink: Arc<dyn ObservationSink>) -> Self {
        Self {
            vms: Arc::default(),
            cgroup_base: cgroup_base.into(),
            sink,
        }
    }

    /// Apply one fact. Reads the kernel.
    #[cfg(test)]
    pub(crate) fn record(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
        fact: Fact,
    ) -> Result<(), OutOfDate> {
        self.record_with_owner(sandbox, execution, fact, None)
    }

    pub(crate) fn record_with_owner(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
        fact: Fact,
        owner: Option<String>,
    ) -> Result<(), OutOfDate> {
        fact.still_awaited()?;
        if let Transition::VerifiedRunning { memory } = fact.transition {
            return self.verified_running(sandbox, execution, fact, memory, owner);
        }
        let Some(metered) = self.current(sandbox, execution) else {
            return Ok(());
        };
        let mut metered = lock(&metered);
        metered.accept(fact)?;
        if metered.continuity != fact.continuity {
            metered.finish(sandbox, &*self.sink);
            return Ok(());
        }
        let before = metered.meter.counters();
        let reading = self.read(sandbox);
        fact.still_awaited()?;
        match fact.transition {
            // A second request means the first one's outcome was never reported.
            Transition::HaltRequested if metered.meter.phase() == Phase::Held => {
                metered.meter.close();
            }
            Transition::HaltRequested => metered.hold(fact.at, &reading),
            Transition::Paused if reading.populated == Some(false) => metered.meter.close(),
            Transition::Paused => {
                let result = metered.meter.paused(reading.cpu_usage_usec);
                metered.close_on_regression(result);
            }
            Transition::PauseFailed => {
                metered.meter.release();
                metered.confirm(fact.at, &reading);
            }
            Transition::VerifiedRunning { .. } => {}
        }
        metered.updated_since(before, wall_time(fact.at));
        match metered.meter.phase() {
            Phase::Closed => metered.finish(sandbox, &*self.sink),
            // Nothing more accrues until the VM resumes.
            Phase::Paused => metered.observe(sandbox, &*self.sink),
            Phase::Running | Phase::Held => {}
        }
        Ok(())
    }

    fn verified_running(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
        fact: Fact,
        memory: Option<MemoryAllocation>,
        owner: Option<String>,
    ) -> Result<(), OutOfDate> {
        if let Some(metered) = self.vm(sandbox) {
            let mut metered = lock(&metered);
            if metered.execution == execution {
                metered.accept(fact)?;
            }
            if metered.execution == execution && metered.continuity == fact.continuity {
                let before = metered.meter.counters();
                let reading = self.read(sandbox);
                fact.still_awaited()?;
                let continued = match reading.populated {
                    Some(true) => metered.continue_running(fact.at, &reading),
                    Some(false) => {
                        metered.meter.close();
                        false
                    }
                    // The next report can still confirm the time since the last.
                    None => true,
                };
                metered.updated_since(before, wall_time(fact.at));
                if continued {
                    // The sender's saved owner, so None means it was cleared.
                    metered.usage_owner_json = owner;
                    return Ok(());
                }
            }
        }
        self.ended(sandbox);
        let reading = self.read(sandbox);
        if reading.populated != Some(true) {
            return Ok(());
        }
        let applied = applied_resources(&self.vm_cgroup(sandbox), memory);
        fact.still_awaited()?;
        let meter = Meter::start(
            Uuid::now_v7(),
            fact.at,
            Baseline {
                cpu_usage_usec: reading.cpu_usage_usec,
                vcpu: applied.vcpu,
                guest_memory_mib: applied.memory_mib,
            },
        );
        self.vms.insert(
            sandbox,
            Arc::new(Mutex::new(Metered {
                usage_owner_json: owner,
                execution,
                last_fact: fact.at,
                updated_at: wall_time(fact.at),
                observed: None,
                finished: false,
                continuity: fact.continuity,
                meter,
            })),
        );
        Ok(())
    }

    /// Run `write`, which changes the VM's limits, and charge each limit from
    /// the instant it landed once a later fact confirms that the VM ran.
    pub(crate) fn resizing<T>(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
        write: impl FnOnce(&mut dyn FnMut(Instant, AppliedLimit)) -> T,
    ) -> T {
        let Some(metered) = self.current(sandbox, execution) else {
            return write(&mut |_, _| {});
        };
        let mut metered = lock(&metered);
        write(&mut |at, limit| metered.meter.limit_applied(at, limit))
    }

    /// The VM is gone, or a new epoch replaces its counters.
    pub(crate) fn ended(&self, sandbox: SandboxId) {
        if let Some((_, metered)) = self.vms.remove(&sandbox) {
            lock(&metered).finish(sandbox, &*self.sink);
        }
    }

    /// The supervisor is exiting and its counters go with it, though the VMs
    /// run on. Call once no operation or pass can still run.
    pub(crate) fn ended_all(&self) {
        let sandboxes: Vec<_> = self.vms.iter().map(|entry| *entry.key()).collect();
        for sandbox in sandboxes {
            self.ended(sandbox);
        }
    }

    /// Report the VMs of one slot: those with newly confirmed usage, and those
    /// found gone. Confirms no time itself.
    pub(crate) fn observe_slot(&self, slot: u8, slots: u8) {
        let due: Vec<_> = self
            .vms
            .iter()
            .filter(|entry| entry.key().as_uuid().as_bytes()[15] % slots == slot)
            .map(|entry| (*entry.key(), Arc::clone(entry.value())))
            .collect();
        for (sandbox, metered) in due {
            if !self.observe_vm(sandbox, &metered) {
                self.vms
                    .remove_if(&sandbox, |_, current| Arc::ptr_eq(current, &metered));
            }
        }
    }

    /// False when the VM is gone.
    fn observe_vm(&self, sandbox: SandboxId, metered: &Mutex<Metered>) -> bool {
        let mut metered = lock(metered);
        // Read with the meter locked, so no newer reading was applied yet.
        if self.populated(sandbox) == Some(false) {
            // The last confirmed counters stand. A pause may have gone
            // unreported since then, for example with metering turned off, and
            // a stop may be removing the cgroup right now.
            metered.finish(sandbox, &*self.sink);
            return false;
        }
        if metered.meter.phase() != Phase::Closed {
            metered.observe(sandbox, &*self.sink);
        }
        true
    }

    #[cfg(test)]
    pub(crate) fn is_metered(&self, sandbox: SandboxId) -> bool {
        self.vms.contains_key(&sandbox)
    }

    fn vm(&self, sandbox: SandboxId) -> Option<Arc<Mutex<Metered>>> {
        self.vms.get(&sandbox).map(|entry| Arc::clone(&entry))
    }

    fn current(
        &self,
        sandbox: SandboxId,
        execution: SandboxActivationAttemptId,
    ) -> Option<Arc<Mutex<Metered>>> {
        self.vm(sandbox)
            .filter(|metered| lock(metered).execution == execution)
    }

    fn vm_cgroup(&self, sandbox: SandboxId) -> PathBuf {
        jailer_cgroup_path_in(&self.cgroup_base, &sandbox.to_string())
    }

    fn read(&self, sandbox: SandboxId) -> Reading {
        let cpu_usage_usec = std::fs::read_to_string(self.vm_cgroup(sandbox).join("cpu.stat"))
            .ok()
            .and_then(|stat| pplx_space_cgroup_v2::cpu::parse_cgroup_cpu_stat(&stat).usage_usec);
        Reading {
            populated: self.populated(sandbox),
            cpu_usage_usec,
        }
    }

    fn populated(&self, sandbox: SandboxId) -> Option<bool> {
        pplx_space_cgroup_v2::occupancy::cgroup_is_quiescent(&self.vm_cgroup(sandbox))
            .ok()
            .map(|quiescent| !quiescent)
    }
}

impl Metered {
    /// Call after any step that may have changed the counters since `before`.
    fn updated_since(&mut self, before: Counters, at: Timestamp) {
        if self.meter.counters() != before {
            self.updated_at = at;
        }
    }

    /// Close the epoch and report its final counters, once.
    fn finish(&mut self, sandbox: SandboxId, sink: &dyn ObservationSink) {
        self.meter.close();
        if !self.finished {
            self.finished = true;
            self.send(sandbox, sink, true);
        }
    }

    /// Report the counters unless they were already.
    fn observe(&mut self, sandbox: SandboxId, sink: &dyn ObservationSink) {
        if self.observed != Some(self.meter.counters()) {
            self.send(sandbox, sink, false);
        }
    }

    fn send(&mut self, sandbox: SandboxId, sink: &dyn ObservationSink, is_final: bool) {
        let counters = self.meter.counters();
        self.observed = Some(counters);
        sink.observe(Observation {
            usage_owner_json: self.usage_owner_json.clone(),
            event_id: Uuid::now_v7(),
            observed_at: self.updated_at,
            is_final,
            sandbox,
            execution: self.execution,
            counters,
        });
    }

    /// Facts apply in the order they held. An earlier one could otherwise start
    /// an epoch over time that is already counted.
    fn accept(&mut self, fact: Fact) -> Result<(), OutOfDate> {
        if fact.at < self.last_fact {
            return Err(OutOfDate);
        }
        self.last_fact = fact.at;
        Ok(())
    }

    /// Continue the epoch at a verified-running report. False when it cannot
    /// be continued.
    fn continue_running(&mut self, at: Instant, reading: &Reading) -> bool {
        match self.meter.phase() {
            Phase::Paused => self.meter.resumed(at, reading.cpu_usage_usec).is_ok(),
            Phase::Running => self
                .meter
                .confirm_running(at, reading.cpu_usage_usec)
                .is_ok(),
            // A held meter still waits for an outcome that was never reported.
            Phase::Held | Phase::Closed => false,
        }
    }

    /// Count running time up to `at` if the VM is still there.
    fn confirm(&mut self, at: Instant, reading: &Reading) {
        match reading.populated {
            Some(true) => {
                let result = self.meter.confirm_running(at, reading.cpu_usage_usec);
                self.close_on_regression(result);
            }
            Some(false) => self.meter.close(),
            None => {}
        }
    }

    fn hold(&mut self, at: Instant, reading: &Reading) {
        match reading.populated {
            Some(true) => {
                let result = self.meter.hold(at, reading.cpu_usage_usec);
                self.close_on_regression(result);
            }
            Some(false) => self.meter.close(),
            // Without proof of running up to now there is nothing to resume from.
            None => {
                if self.meter.phase() == Phase::Running {
                    self.meter.close();
                }
            }
        }
    }

    fn close_on_regression(&mut self, result: Result<(), CounterRegressed>) {
        if let Err(error) = result {
            tracing::warn!(execution_id = %self.execution, %error, "sandbox usage epoch cannot continue");
            self.meter.close();
        }
    }
}

/// The wall clock when `at` was now.
fn wall_time(at: Instant) -> Timestamp {
    let now = Timestamp::now();
    now.checked_sub(at.elapsed()).unwrap_or(now)
}

fn lock(metered: &Mutex<Metered>) -> MutexGuard<'_, Metered> {
    metered.lock().unwrap_or_else(PoisonError::into_inner)
}
