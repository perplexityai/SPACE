//! The pin repair's pacing: how one node step runs batches of the sink's
//! pin repair ([`DrainV2Sink::repair_pins`]) under a fixed time budget, and
//! where the next step resumes.
//!
//! A pass has two phases. The target phase walks the node's ordered target
//! keyset, a batch at a time, which also covers the rows naming the node by
//! both pointers. The active phase then takes the rows naming it by
//! `active_node_id` alone: once per step, outside any lock, a capped
//! discovery ([`DrainV2Sink::discover_active_pins`]) reads their ids past the
//! phase's cursor, and the step feeds them, a batch at a time, to the same
//! locked, re-checked, proving batch. The pass keeps only each phase's
//! cursor, the last id it went through, never the ids it fetched: a step
//! that stops early leaves the rest to the next step's own discovery. The
//! pass ends only when a discovery past the cursor came back under its cap
//! and the step went through every id it returned.
//!
//! A discovery that returns after shutdown began, or past the step's budget,
//! is dropped before anything reads it: the step starts no batch on it and
//! never ends the pass on it, and the next step reads again from the same
//! cursor. A discovery must so fit inside one step's budget for the active
//! phase to move: one that always outlasts it holds the pass, and the node,
//! where they are, its log saying so each step.

use super::*;

/// How long one node step may run repair batches before it stops and
/// leaves the rest to the next tick. Each batch is a short transaction of
/// its own, so the budget bounds how long the step holds up its tick, not
/// any lock. A longer budget repairs a node with many pins in fewer ticks;
/// a shorter one returns sooner to the tick's other nodes (it runs
/// [`NODE_CONCURRENCY`] steps at once) and to shutdown, whose grace
/// (`SHUTDOWN_DRAIN_TIMEOUT`, 10 s) a step must fit inside. A batch or an
/// active-only discovery already running when the budget ends finishes
/// first; what a discovery read past the budget is dropped unread.
pub(super) const PIN_REPAIR_STEP_BUDGET: Duration = Duration::from_secs(3);

/// How many held rows a pass keeps, to name them when the fence refuses.
const HOLD_SAMPLE: usize = 3;

/// The most active-only ids one step's discovery returns, the store's own
/// cap (`MAX_ACTIVE_DISCOVERY`, 16 bytes an id, 64 KiB). Above it the step
/// works through those, and the next step's discovery resumes after the last
/// one: the pass can't end, nor the node move on, while it is cut.
pub(super) const ACTIVE_DISCOVERY_CAP: u32 =
    pplx_space_sandbox_store::drain_terminate::pin_repair::MAX_ACTIVE_DISCOVERY;

/// How many ids one batch of the active phase takes: the store's batch.
const ACTIVE_BATCH: usize =
    pplx_space_sandbox_store::drain_terminate::pin_repair::MAX_REPAIR_BATCH as usize;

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
    /// The last active-only id the pass has been through; none before the
    /// active phase's first batch.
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
/// go on. Each batch and discovery is logged; nothing about the pass is
/// stored.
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
    // This step's discovery: the ids it returned, how far the step got
    // through them, and whether more follow. Never kept past the step.
    let mut discovered: Option<(ActivePins, usize)> = None;
    loop {
        if shutdown.is_cancelled() {
            repairs.save(node.id, pass);
            return Repaired::Paused { contended: false };
        }
        // The active-only ids this batch is handed, and how far through the
        // step's discovery they reach.
        let mut chunk: Vec<SandboxId> = Vec::new();
        let mut reached = 0;
        let work = match pass.phase {
            Phase::Target => RepairWork::Target {
                after: pass.after_target,
            },
            Phase::Active => {
                let (found, done) = match discovered.take() {
                    Some(step) => step,
                    None => {
                        let started = Instant::now();
                        let read = sink
                            .discover_active_pins(node.id, pass.after_active, ACTIVE_DISCOVERY_CAP)
                            .await;
                        // The read took time: shutdown may have begun, or the
                        // budget run out, while it ran. Either way, nothing it
                        // returned starts a batch or ends the pass.
                        if shutdown.is_cancelled() || Instant::now() >= deadline {
                            tracing::info!(
                                node_id = %node.id,
                                generation,
                                after = ?pass.after_active,
                                shutdown = shutdown.is_cancelled(),
                                elapsed_ms = started.elapsed().as_millis() as u64,
                                "node_drain v2: pin repair active-only discovery returned past \
                                 the step; the next tick reads again"
                            );
                            repairs.save(node.id, pass);
                            return Repaired::Paused { contended: false };
                        }
                        match read {
                            Ok(found) => {
                                tracing::info!(
                                    node_id = %node.id,
                                    generation,
                                    after = ?pass.after_active,
                                    ids = found.ids.len(),
                                    overflow = found.overflow,
                                    elapsed_ms = started.elapsed().as_millis() as u64,
                                    "node_drain v2: pin repair active-only discovery"
                                );
                                (found, 0)
                            }
                            Err(error) => {
                                repairs.save(node.id, pass);
                                return Repaired::Failed(error);
                            }
                        }
                    }
                };
                if done >= found.ids.len() {
                    if found.overflow {
                        // Cut at its cap: the next step's discovery resumes
                        // after the last id this one went through.
                        repairs.save(node.id, pass);
                        return Repaired::Paused { contended: false };
                    }
                    repairs.end(node.id);
                    return Repaired::Done(pass.held);
                }
                reached = (done + ACTIVE_BATCH).min(found.ids.len());
                chunk = found.ids.get(done..reached).unwrap_or_default().to_vec();
                discovered = Some((found, done));
                RepairWork::Ids(&chunk)
            }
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
            Phase::Active => {
                // The last id this batch was handed, whatever it did with
                // it: the cursor is what the step attempted.
                pass.after_active = chunk.last().copied().or(pass.after_active);
                if let Some((_, done)) = discovered.as_mut() {
                    *done = reached;
                }
            }
        }
        if Instant::now() >= deadline {
            repairs.save(node.id, pass);
            return Repaired::Paused { contended: false };
        }
    }
}

/// The status of a node whose repair pass paused before `next`, the move it
/// waits for. A progress line, not a hold: it doesn't change while the pass
/// goes on, so it is written once.
pub(super) fn repair_progress(next: &str, contended: bool) -> String {
    let mut status = format!(
        "pin repair in progress: releasing the suspended rows a wake restores elsewhere \
         before {next}; the next tick resumes"
    );
    if contended {
        status.push_str(" (another writer held a row's lock)");
    }
    status
}
