//! The pin repair's pacing: how one terminating node's step runs batches of
//! the sink's pin repair ([`DrainV2Sink::repair_pins`]) under a fixed time
//! budget, before the fence, and where the next step resumes.
//!
//! A pass has two phases, each a keyset of its own that the pass walks a
//! batch at a time. The target phase walks the node's ordered target
//! keyset, which also covers the rows naming the node by both pointers. The
//! active phase then walks the rows naming it by `active_node_id` alone:
//! each batch reads the next of them after the phase's cursor, before it
//! takes the node's lock, then locks, re-checks and proves them as a target
//! batch does. The pass keeps only each phase's cursor, the last row a batch
//! took up; it ends when a batch of the active phase comes back short.

use super::*;

/// How long one node step may run repair batches before it stops and
/// leaves the rest to the next tick. Each batch is a transaction of its
/// own. A longer budget repairs a node with many pins in fewer ticks; a
/// shorter one returns sooner to the tick's other nodes (it runs
/// [`NODE_CONCURRENCY`] steps at once) and to shutdown.
///
/// The budget and the shutdown check run only between batches, so a batch
/// already running when the budget ends or shutdown begins finishes first.
/// Each of its lock waits is at most the store's `REPAIR_LOCK_TIMEOUT`
/// (2 s), and the waits can add up across the rows the batch locks; the
/// batch sets no statement timeout, so only one set for the role or the
/// database caps it. While it runs it holds the node's row and the batch's
/// sandbox rows, so a wake or a delete of one of those sandboxes waits. A
/// batch that finishes commits; one cut off by process exit rolls back, and
/// the next leader starts the node's pass again.
pub(super) const PIN_REPAIR_STEP_BUDGET: Duration = Duration::from_secs(3);

/// How many held rows a pass keeps, to name them when the fence refuses.
const HOLD_SAMPLE: usize = 3;

/// Which phase a pass is in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Phase {
    /// The target keyset, after the cursor.
    #[default]
    Target,
    /// The active-only rows, after the cursor.
    Active,
}

/// A node's repair pass, as far as it got: in memory only, so a controller
/// that restarts, or takes over from another, starts the pass again from
/// the first row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Pass {
    generation: u64,
    phase: Phase,
    /// The last target candidate the pass has been through; none at its
    /// start.
    after_target: Option<SandboxId>,
    /// The last active-only candidate the pass has been through; none
    /// before the active phase's first batch.
    after_active: Option<SandboxId>,
    released: u64,
    batches: u64,
    /// The first held rows, each with why: at most [`HOLD_SAMPLE`].
    held: Vec<(SandboxId, String)>,
}

/// Every node's repair pass, by node.
#[derive(Debug, Default)]
pub(super) struct PinRepairs {
    passes: Mutex<HashMap<NodeId, Pass>>,
}

impl PinRepairs {
    /// `node_id`'s pass under `generation`: where it got, or a new one from
    /// the first row when it has none under that generation.
    fn resume(&self, node_id: NodeId, generation: u64) -> Pass {
        self.lock()
            .get(&node_id)
            .filter(|pass| pass.generation == generation)
            .cloned()
            .unwrap_or(Pass {
                generation,
                ..Pass::default()
            })
    }

    fn save(&self, node_id: NodeId, pass: Pass) {
        self.lock().insert(node_id, pass);
    }

    fn end(&self, node_id: NodeId) {
        self.lock().remove(&node_id);
    }

    /// Keep only the listed nodes' passes.
    pub(super) fn retain(&self, listed: &[NodeId]) {
        self.lock().retain(|node_id, _| listed.contains(node_id));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<NodeId, Pass>> {
        self.passes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// What one step's repair came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Repaired {
    /// The pass reached the last row: what it held, a sample, each with why.
    /// The rows it held still name the node; the fence's reference check
    /// refuses the node and names them.
    Done(Vec<(SandboxId, String)>),
    /// The budget ran out, shutdown began, or a row's lock was held past the
    /// batch's bound (`contended`): the next tick resumes the pass.
    Paused { contended: bool },
    /// The row is no longer the drain the tick listed with the report it
    /// stored, or it is fenced: the step does nothing more.
    Moved,
    /// A batch failed: why. The next tick resumes the pass.
    Failed(String),
}

/// The full captures `report` lists evacuated, by sandbox: the repair
/// releases such a row only on the capture listed. An entry that doesn't
/// parse is left out; a finished report records none such.
fn listed(report: &StoredV2Report) -> HashMap<SandboxId, Uuid> {
    report
        .evacuated
        .iter()
        .filter(|entry| entry.artifact_kind == StoredV2ArtifactKind::Full)
        .filter_map(|entry| {
            Some((
                entry.sandbox_id.parse().ok()?,
                entry.artifact_id.parse().ok()?,
            ))
        })
        .collect()
}

/// Run `node`'s pin repair under `generation`, bound to `report`, the clean
/// report this tick stored: batches resuming its pass, until the pass ends,
/// [`PIN_REPAIR_STEP_BUDGET`] runs out, `shutdown` begins, or a batch can't
/// go on. Each batch is logged; nothing about the pass is stored.
pub(super) async fn repair_pins<S: DrainV2Sink>(
    sink: &S,
    node: &V2Node,
    generation: u64,
    report: &StoredV2Report,
    repairs: &PinRepairs,
    shutdown: &CancellationToken,
) -> Repaired {
    let listed = listed(report);
    let deadline = Instant::now() + PIN_REPAIR_STEP_BUDGET;
    let mut pass = repairs.resume(node.id, generation);
    loop {
        if shutdown.is_cancelled() {
            repairs.save(node.id, pass);
            return Repaired::Paused { contended: false };
        }
        let work = match pass.phase {
            Phase::Target => RepairWork::Target {
                after: pass.after_target,
            },
            Phase::Active => RepairWork::Active {
                after: pass.after_active,
            },
        };
        let batch = match sink
            .repair_pins(node, generation, report.reported_at, &listed, work)
            .await
        {
            Ok(PinRepair::Batch(batch)) => batch,
            Ok(PinRepair::Moved) => {
                repairs.end(node.id);
                return Repaired::Moved;
            }
            Ok(PinRepair::Contended) => {
                tracing::info!(
                    node_id = %node.id,
                    generation,
                    phase = ?pass.phase,
                    "node_drain v2: a pin repair batch found a row locked; the next tick resumes"
                );
                repairs.save(node.id, pass);
                return Repaired::Paused { contended: true };
            }
            Err(error) => {
                repairs.save(node.id, pass);
                return Repaired::Failed(error);
            }
        };
        pass.batches += 1;
        pass.released += batch.released.len() as u64;
        let room = HOLD_SAMPLE.saturating_sub(pass.held.len());
        pass.held.extend(batch.held.iter().take(room).cloned());
        tracing::info!(
            node_id = %node.id,
            generation,
            phase = ?pass.phase,
            batch = pass.batches,
            released = batch.released.len(),
            held = batch.held.len(),
            pass_released = pass.released,
            last = ?batch.last,
            end = batch.end,
            "node_drain v2: pin repair batch"
        );
        match pass.phase {
            Phase::Target if batch.end => pass.phase = Phase::Active,
            Phase::Target => pass.after_target = batch.last,
            Phase::Active if batch.end => {
                repairs.end(node.id);
                return Repaired::Done(pass.held);
            }
            Phase::Active => pass.after_active = batch.last,
        }
        if Instant::now() >= deadline {
            repairs.save(node.id, pass);
            return Repaired::Paused { contended: false };
        }
    }
}

/// The status of a terminating node whose repair pass paused before the
/// fence. A progress line, not a hold: it doesn't change while the pass goes
/// on, so it is written once.
pub(super) fn repair_progress(contended: bool) -> String {
    let mut status = "pin repair in progress: releasing the suspended rows a wake restores \
                      elsewhere before the fence; the next tick resumes"
        .to_owned();
    if contended {
        status.push_str(" (another writer held a row's lock)");
    }
    status
}
