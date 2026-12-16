//! The node's activation seal, and the VM activations and node-local artifact
//! producers in flight, which a drain reports as pending.
//!
//! While sealed under a generation, the seal refuses every VM activation: the
//! cold boot of a sandbox, the restore of one from a snapshot and the resume
//! of a resident paused VM. It also decides the node-local writers that
//! would leave something new for a drain to find, each by its class. The
//! node's write gate (`crate::service::write_gate`) is the one place either
//! is asked: activations through `SandboxManagerService::admit_vm_activation`,
//! writers by their class. The admissions here take the gate's
//! [`GateKey`], which only the gate makes. The seal is the `activation_seal`
//! row in sandbox-manager's database, read once when the service is built
//! and kept in memory, so it holds across a restart and an admission reads
//! no database for it.
//!
//! The seal is in one of three states: unsealed, sealed under a generation, or
//! unknown, when the startup read failed. The unread row may seal a node
//! already reported drained, so only work allowed on a sealed node can
//! proceed. Other writers and VM activations get a retryable `Unavailable`
//! ([`ACTIVATION_SEAL_UNREADABLE_MARKER`]). [`ActivationSeal::recover`] retries
//! the read with bounded backoff, off the async runtime and without the
//! state lock, so admissions are refused, not blocked, meanwhile. It
//! then publishes what it read under the state lock, only while the seal is
//! still unknown: a seal or cancel that read the row in between wins. While
//! it still can't read, it logs a warning every [`UNREADABLE_WARN_INTERVAL`]
//! naming the error and how long the seal has been unknown.
//!
//! Each admitted activation holds an [`ActivationInFlightToken`] from
//! admission until its last step finishes or fails, including the finalizer
//! it detaches, and each writer admitted as a producer holds an
//! [`ArtifactProducerToken`] until it ends. The seal state lock orders every
//! admission against every seal: one is admitted and registered entirely
//! before a seal lands, and counts as in flight, or is refused. A drain
//! reports both as pending: a producer admitted before the seal may not have
//! written what it leaves when a drain's pass reads the node, and a first
//! materialization has no row for the drain to find until it adopts one.
//!
//! Generations only move forward, and one drain seals the node at a time.
//! Sealed under a generation, the node refuses a seal under any other, and a
//! cancel of an earlier one. A cancel of the seal's generation, or a later
//! one, unseals and leaves the cancel's generation as the tombstone: no seal at or
//! below it is taken again. Each refusal is a `FailedPrecondition` naming
//! both generations.
//!
//! A refusal of sealed work is a [`SealRefusal`], which names what it
//! refused: an activation, a runtime upgrade, or another writer. Its status
//! carries [`ACTIVATIONS_SEALED_MARKER`], or, while the seal is unknown,
//! [`ACTIVATION_SEAL_UNREADABLE_MARKER`]. A writer whose rule needs the
//! sandbox's row on a known sealed node is refused as retryable, with neither
//! marker, while that row can't be read.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::db::SharedConnection;
use crate::db::activation_seal::{ActivationSealRecord, write_activation_seal};
use crate::service::write_gate::GateKey;

/// The marker in the `FailedPrecondition` status a sealed node refuses a VM
/// activation or a node-local writer with, the contract's one definition,
/// which the API matches. The node refuses the same work until it is
/// unsealed: an activation, or a runtime upgrade of a sandbox without a VM,
/// lands on another node once the drain has made the sandbox durable, and
/// another writer's refusal holds until the drain is cancelled.
pub(crate) use pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER;

/// The marker in the `Unavailable` status a node whose seal row couldn't be
/// read refuses a VM activation or seal-dependent writer with. The background
/// read clears it within seconds once the row reads, so a caller may retry.
pub(crate) const ACTIVATION_SEAL_UNREADABLE_MARKER: &str = "activation seal unreadable; retrying";

/// Why the seal refused a VM activation or a node-local writer of
/// `sandbox_id`. Its status ([`Status::from`]) is the one the wire has always
/// carried, which the API classifies on.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum SealRefusal {
    /// A VM activation, `activation` naming its kind, on a node sealed under
    /// `generation`: placed again on another node once the drain has made
    /// the sandbox durable.
    #[error(
        "{} (generation {generation}); refusing the {activation} activation of sandbox \
         {sandbox_id}",
        ACTIVATIONS_SEALED_MARKER
    )]
    Activation {
        activation: &'static str,
        sandbox_id: String,
        generation: u64,
    },
    /// A VM activation while the seal row can't be read: retryable here once
    /// the background read publishes the row.
    #[error(
        "{}; refusing the {activation} activation of sandbox {sandbox_id}",
        ACTIVATION_SEAL_UNREADABLE_MARKER
    )]
    ActivationUnreadable {
        activation: &'static str,
        sandbox_id: String,
    },
    /// A writer not known to be safe under seal. Retry once the seal is known.
    #[error(
        "{}; refusing the {work} of sandbox {sandbox_id}",
        ACTIVATION_SEAL_UNREADABLE_MARKER
    )]
    WriterUnreadable {
        work: &'static str,
        sandbox_id: String,
    },
    /// A runtime upgrade's fence of a sandbox that has no VM on a node
    /// sealed under `generation` and isn't stopped:
    /// like an activation, it lands on another node once the drain has made
    /// the sandbox durable.
    #[error(
        "{} (generation {generation}); refusing the {step} of sandbox {sandbox_id}, which \
         has no VM on this node",
        ACTIVATIONS_SEALED_MARKER
    )]
    RuntimeUpgrade {
        step: &'static str,
        sandbox_id: String,
        generation: u64,
    },
    /// Another node-local writer, `work` naming it, on a node sealed under
    /// `generation`: a producer for a sandbox without a VM, an idle auto-stop,
    /// or a first materialization.
    #[error(
        "{} (generation {generation}); refusing the {work} of sandbox {sandbox_id}",
        ACTIVATIONS_SEALED_MARKER
    )]
    Writer {
        work: &'static str,
        sandbox_id: String,
        generation: u64,
    },
    /// A writer, `work` naming it, whose admission on a sealed node needs
    /// the sandbox's row, which couldn't be read: retryable here, since the
    /// row may read on a retry.
    #[error(
        "can't read sandbox {sandbox_id}'s row to admit its {work} on a sealed node; retry: \
         {error}"
    )]
    RowUnreadable {
        work: &'static str,
        sandbox_id: String,
        error: String,
    },
}

impl From<SealRefusal> for Status {
    fn from(refusal: SealRefusal) -> Self {
        let message = refusal.to_string();
        match refusal {
            SealRefusal::ActivationUnreadable { .. }
            | SealRefusal::WriterUnreadable { .. }
            | SealRefusal::RowUnreadable { .. } => Status::unavailable(message),
            SealRefusal::Activation { .. }
            | SealRefusal::RuntimeUpgrade { .. }
            | SealRefusal::Writer { .. } => Status::failed_precondition(message),
        }
    }
}

/// The seal as an admission reads it, under the state lock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SealReading {
    /// Never sealed, or cancelled: the tombstone admits everything.
    Unsealed,
    Sealed {
        generation: u64,
    },
    /// The row couldn't be read.
    Unknown,
}

/// The first and the longest wait between two reads of a seal row that
/// couldn't be read.
const RECOVERY_BACKOFF_INITIAL: Duration = Duration::from_millis(100);
const RECOVERY_BACKOFF_MAX: Duration = Duration::from_secs(2);

/// How often a seal row that stays unreadable logs a warning, the startup
/// error being the first line.
const UNREADABLE_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// The seal and the activations and artifact producers in flight, read
/// together.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ActivationSealStatus {
    /// The generation the node is sealed under.
    pub(crate) sealed_generation: Option<u64>,
    /// The sandbox of each activation in flight, oldest first.
    pub(crate) in_flight: Vec<String>,
    /// The sandbox of each node-local artifact producer in flight, oldest
    /// first.
    pub(crate) producers_in_flight: Vec<String>,
}

pub(crate) struct ActivationSeal {
    state: Mutex<SealState>,
    in_flight: Arc<InFlightRegistry>,
    producers: Arc<InFlightRegistry>,
}

struct SealState {
    /// The persisted row as last read or written, or why the last read
    /// failed: the seal is unknown then, and refuses every activation until
    /// a read succeeds ([`SealState::read_again`]).
    record: Result<Option<ActivationSealRecord>, String>,
    /// While the seal is unknown: since when, and when it last logged above
    /// debug level.
    unreadable: Option<Unreadable>,
}

#[derive(Clone, Copy)]
struct Unreadable {
    since: Instant,
    last_logged: Instant,
}

impl Unreadable {
    fn start() -> Self {
        let now = Instant::now();
        Self {
            since: now,
            last_logged: now,
        }
    }
}

impl SealState {
    fn is_unknown(&self) -> bool {
        self.record.is_err()
    }

    fn sealed_generation(&self) -> Option<u64> {
        self.record
            .as_ref()
            .ok()
            .copied()
            .flatten()
            .filter(|record| record.sealed)
            .map(|record| record.generation)
    }

    fn reading(&self) -> SealReading {
        match self.sealed_generation() {
            Some(generation) => SealReading::Sealed { generation },
            None if self.is_unknown() => SealReading::Unknown,
            None => SealReading::Unsealed,
        }
    }

    /// The readable row, `None` on a node never sealed or cancelled. A row
    /// the last read couldn't read is read again first; one that still can't
    /// be read refuses the seal or cancel that asked.
    fn current(&mut self, db: &SharedConnection) -> Result<Option<ActivationSealRecord>, Status> {
        if self.is_unknown() {
            let conn = db
                .lock()
                .map_err(|_| Status::internal("sandbox database mutex poisoned"))?;
            self.read_again(&conn);
        }
        self.record
            .as_ref()
            .copied()
            .map_err(|error| Status::internal(format!("activation seal unreadable: {error}")))
    }

    /// Read the row again while the seal is unknown, and publish it once it
    /// reads, which the caller does under the state lock, so no activation is
    /// admitted between the read and its publication.
    fn read_again(&mut self, conn: &crate::db::Connection) {
        if !self.is_unknown() {
            return;
        }
        self.publish_read(
            crate::db::read::activation_seal(conn).map_err(|error| error.to_string()),
        );
    }

    /// Publish a read of the row while the seal is unknown. Logs the
    /// recovery once: nothing makes a known seal unknown again.
    fn publish_read(&mut self, read: Result<Option<ActivationSealRecord>, String>) {
        if !self.is_unknown() {
            return;
        }
        match read {
            Ok(record) => {
                self.record = Ok(record);
                let unreadable_secs = self
                    .unreadable
                    .take()
                    .map_or(0, |unreadable| unreadable.since.elapsed().as_secs());
                match record.filter(|record| record.sealed) {
                    Some(sealed) => tracing::info!(
                        generation = sealed.generation,
                        unreadable_secs,
                        "read the activation seal again: VM activations are sealed"
                    ),
                    None => tracing::info!(
                        unreadable_secs,
                        "read the activation seal again: VM activations are admitted"
                    ),
                }
            }
            Err(error) => {
                let now = Instant::now();
                let unreadable = self.unreadable.get_or_insert_with(Unreadable::start);
                if now.duration_since(unreadable.last_logged) >= UNREADABLE_WARN_INTERVAL {
                    unreadable.last_logged = now;
                    tracing::warn!(
                        %error,
                        unreadable_secs = now.duration_since(unreadable.since).as_secs(),
                        "the activation seal is still unreadable; refusing VM activations and \
                         seal-dependent writers"
                    );
                } else {
                    tracing::debug!(%error, "the activation seal is still unreadable");
                }
                self.record = Err(error);
            }
        }
    }
}

impl ActivationSeal {
    /// Read the persisted seal. A read that fails leaves the seal unknown,
    /// refusing every activation until [`Self::recover`] or a seal or cancel
    /// reads the row.
    pub(crate) fn load(conn: &crate::db::Connection) -> Self {
        let record = crate::db::read::activation_seal(conn).map_err(|error| {
            tracing::error!(
                %error,
                "cannot read the activation seal; refusing VM activations and seal-dependent \
                 writers until it reads"
            );
            error.to_string()
        });
        if let Ok(Some(current)) = record
            && current.sealed
        {
            tracing::info!(
                generation = current.generation,
                "sandbox-manager starts with VM activations sealed"
            );
        }
        Self {
            state: Mutex::new(SealState {
                unreadable: record.is_err().then(Unreadable::start),
                record,
            }),
            in_flight: Arc::new(InFlightRegistry::default()),
            producers: Arc::new(InFlightRegistry::default()),
        }
    }

    /// A never-sealed seal for code under test that has no service database.
    #[cfg(test)]
    pub(crate) fn unsealed() -> Self {
        Self {
            state: Mutex::new(SealState {
                record: Ok(None),
                unreadable: None,
            }),
            in_flight: Arc::new(InFlightRegistry::default()),
            producers: Arc::new(InFlightRegistry::default()),
        }
    }

    /// Read the row again in the background while the startup read left the
    /// seal unknown; nothing to do once it is known.
    pub(crate) fn spawn_recovery(
        self: &Arc<Self>,
        db: SharedConnection,
        shutdown: CancellationToken,
        task_tracker: &tokio_util::task::TaskTracker,
    ) {
        if !self.lock_state().is_unknown() {
            return;
        }
        task_tracker.spawn(Arc::clone(self).recover(
            db,
            shutdown,
            RECOVERY_BACKOFF_INITIAL,
            RECOVERY_BACKOFF_MAX,
        ));
    }

    /// Read the row again, waiting `initial` and then twice as long each
    /// time up to `max`, until it reads or `shutdown` is cancelled. A seal or
    /// cancel that reads it first ends the retry.
    pub(crate) async fn recover(
        self: Arc<Self>,
        db: SharedConnection,
        shutdown: CancellationToken,
        initial: Duration,
        max: Duration,
    ) {
        let mut delay = initial;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(delay) => {}
            }
            if !self.lock_state().is_unknown() {
                return;
            }
            // Off the runtime, holding only the database's own mutex: the
            // state lock stays free for activations, which it refuses as
            // retryable meanwhile, and for a seal or cancel.
            let read_db = db.clone();
            let read = tokio::task::spawn_blocking(move || match read_db.lock() {
                Ok(conn) => {
                    crate::db::read::activation_seal(&conn).map_err(|error| error.to_string())
                }
                Err(_) => Err(POISONED_DATABASE.to_owned()),
            })
            .await;
            if self.publish_recovered(joined_read(read)) {
                return;
            }
            delay = delay.saturating_mul(2).min(max);
        }
    }

    /// Publish a background read of the row under the state lock, only while
    /// the seal is still unknown: a seal or cancel that read the row since
    /// wins. Whether the seal is known now.
    fn publish_recovered(&self, read: Result<Option<ActivationSealRecord>, String>) -> bool {
        let mut state = self.lock_state();
        state.publish_read(read);
        !state.is_unknown()
    }

    /// Refuse an activation while sealed or unknown, without admitting it.
    /// `activation` names its kind in the refusal.
    pub(crate) fn check(
        &self,
        _gate: &GateKey,
        activation: &'static str,
        sandbox_id: &str,
    ) -> Result<(), SealRefusal> {
        refuse_while_sealed(&self.lock_state(), activation, sandbox_id)
    }

    /// Admit one VM activation, or refuse it while sealed or unknown. The token counts
    /// the activation as in flight until it is dropped.
    pub(crate) fn admit(
        &self,
        _gate: &GateKey,
        activation: &'static str,
        sandbox_id: &str,
    ) -> Result<ActivationInFlightToken, SealRefusal> {
        let state = self.lock_state();
        refuse_while_sealed(&state, activation, sandbox_id)?;
        // Registered before the state lock is released, so a seal that
        // lands next finds it in flight.
        Ok(self.in_flight.register(sandbox_id))
    }

    /// Admit a node-local writer of `sandbox_id` as `decide` rules on the
    /// seal as it stands, under the state lock, so no seal lands between the
    /// decision and the registration. `decide` answers whether the writer
    /// counts as an artifact producer in flight; one that does is registered
    /// before the lock is released and counted until its token drops.
    /// `decide` may read the sandbox's row: the state lock is taken before
    /// the database's, as a seal takes them.
    pub(crate) fn admit_writer(
        &self,
        _gate: &GateKey,
        sandbox_id: &str,
        decide: impl FnOnce(SealReading) -> Result<bool, SealRefusal>,
    ) -> Result<Option<ArtifactProducerToken>, SealRefusal> {
        let state = self.lock_state();
        let counted = decide(state.reading())?;
        Ok(counted.then(|| ArtifactProducerToken {
            _in_flight: self.producers.register(sandbox_id),
        }))
    }

    /// Seal under `generation`, persisted before the seal takes effect. The
    /// same generation again changes nothing. One drain seals the node at a
    /// time: sealed under another generation, the node refuses the seal,
    /// later or earlier, so no drain takes over another's. Unsealed, a
    /// generation at or below the cancelled one is refused, so a drain call
    /// that arrives after its own cancel seals nothing. Each refusal names
    /// both generations and changes nothing.
    pub(crate) fn seal(&self, db: &SharedConnection, generation: u64) -> Result<(), Status> {
        validate_generation(generation)?;
        let mut state = self.lock_state();
        let current = state.current(db)?;
        if let Some(current) = current {
            if current.sealed && current.generation == generation {
                return Ok(());
            }
            if current.sealed || generation <= current.generation {
                return Err(refuse_seal(current, generation));
            }
        }
        let record = ActivationSealRecord {
            generation,
            sealed: true,
        };
        persist(db, record)?;
        state.record = Ok(Some(record));
        drop(state);
        tracing::info!(generation, "sealed sandbox-manager VM activations");
        Ok(())
    }

    /// Cancel `generation`: clear the seal if it is under `generation` or an
    /// earlier one, and keep `generation` as the cancelled tombstone, so no
    /// seal at or below it is taken again, even one whose call arrives after
    /// this cancel. A cancel at or below the tombstone keeps it. A cancel
    /// below the current seal's generation is refused, naming both, and
    /// changes nothing. Returns the tombstone: the generation at or below
    /// which the node now refuses seals.
    pub(crate) fn unseal(&self, db: &SharedConnection, generation: u64) -> Result<u64, Status> {
        validate_generation(generation)?;
        let mut state = self.lock_state();
        let current = state.current(db)?;
        if let Some(current) = current
            && current.sealed
            && generation < current.generation
        {
            return Err(Status::failed_precondition(format!(
                "activations are sealed under generation {}; refusing the cancel of the \
                 earlier generation {generation}",
                current.generation
            )));
        }
        let record = ActivationSealRecord {
            generation: current.map_or(generation, |current| current.generation.max(generation)),
            sealed: false,
        };
        persist(db, record)?;
        state.record = Ok(Some(record));
        drop(state);
        if let Some(sealed) = current.filter(|current| current.sealed) {
            tracing::info!(
                generation,
                sealed_generation = sealed.generation,
                tombstone = record.generation,
                "unsealed sandbox-manager VM activations"
            );
        }
        Ok(record.generation)
    }

    /// A missing sealed generation alone can also mean an unreadable row.
    pub(crate) fn is_known_unsealed(&self) -> bool {
        self.lock_state().reading() == SealReading::Unsealed
    }

    /// Why the seal row couldn't be read, while the last read failed and no
    /// seal or cancel has read it since; a preview can't report it then.
    pub(crate) fn read_error(&self) -> Option<String> {
        self.lock_state().record.as_ref().err().cloned()
    }

    /// The seal and the activations and producers in flight, read under the
    /// state lock every admission registers under, so both lists are the
    /// ones admitted under the seal read with them.
    pub(crate) fn status(&self) -> ActivationSealStatus {
        let state = self.lock_state();
        ActivationSealStatus {
            sealed_generation: state.sealed_generation(),
            in_flight: self.in_flight.list(),
            producers_in_flight: self.producers.list(),
        }
    }

    /// The service tests' leak check: fails while any activation or artifact
    /// producer is still counted in flight.
    #[cfg(test)]
    #[track_caller]
    pub(crate) fn assert_quiesced(&self) {
        let in_flight = self.in_flight.list();
        assert!(
            in_flight.is_empty(),
            "activations still in flight: {in_flight:?}"
        );
        let producers = self.producers.list();
        assert!(
            producers.is_empty(),
            "artifact producers still in flight: {producers:?}"
        );
    }

    fn lock_state(&self) -> MutexGuard<'_, SealState> {
        // Every critical section leaves the state whole before it can panic.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn refuse_while_sealed(
    state: &SealState,
    activation: &'static str,
    sandbox_id: &str,
) -> Result<(), SealRefusal> {
    match state.reading() {
        SealReading::Unsealed => Ok(()),
        SealReading::Sealed { generation } => Err(SealRefusal::Activation {
            activation,
            sandbox_id: sandbox_id.to_owned(),
            generation,
        }),
        SealReading::Unknown => Err(SealRefusal::ActivationUnreadable {
            activation,
            sandbox_id: sandbox_id.to_owned(),
        }),
    }
}

/// The refusal of a seal under `generation` while the row is `current`:
/// sealed under another generation, or cancelled at or above it.
fn refuse_seal(current: ActivationSealRecord, generation: u64) -> Status {
    Status::failed_precondition(if current.sealed {
        format!(
            "activations are sealed under generation {}; refusing a seal under generation \
             {generation}: one drain seals the node at a time",
            current.generation
        )
    } else {
        format!(
            "generation {generation} is not after the cancelled generation {}; refusing the \
             seal",
            current.generation
        )
    })
}

fn validate_generation(generation: u64) -> Result<(), Status> {
    if generation == 0 || i64::try_from(generation).is_err() {
        return Err(Status::invalid_argument(
            "generation must be nonzero and at most 2^63 - 1",
        ));
    }
    Ok(())
}

fn persist(db: &SharedConnection, record: ActivationSealRecord) -> Result<(), Status> {
    let conn = db
        .lock()
        .map_err(|_| Status::internal("sandbox database mutex poisoned"))?;
    write_activation_seal(&conn, record)
        .map_err(|error| Status::internal(format!("persist the activation seal: {error}")))
}

/// The sandbox of each activation in flight, by a token id issued in order.
#[derive(Default)]
struct InFlightRegistry {
    entries: Mutex<BTreeMap<u64, String>>,
    next_id: AtomicU64,
}

impl InFlightRegistry {
    fn register(self: &Arc<Self>, sandbox_id: &str) -> ActivationInFlightToken {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.lock_entries().insert(id, sandbox_id.to_owned());
        ActivationInFlightToken {
            registry: Arc::clone(self),
            id,
        }
    }

    fn release(&self, id: u64) {
        self.lock_entries().remove(&id);
    }

    fn list(&self) -> Vec<String> {
        self.lock_entries().values().cloned().collect()
    }

    fn lock_entries(&self) -> MutexGuard<'_, BTreeMap<u64, String>> {
        // A token dropped while unwinding must still release its entry.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Counts one VM activation as in flight until dropped, on
/// success, error, cancellation or unwinding alike. Separate from the
/// activation limiter's permit, which an activation gives back as soon as
/// node-manager answers its launch or resume.
#[must_use = "dropping the token ends the activation's in-flight count"]
pub(crate) struct ActivationInFlightToken {
    registry: Arc<InFlightRegistry>,
    id: u64,
}

impl std::fmt::Debug for ActivationInFlightToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ActivationInFlightToken")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Drop for ActivationInFlightToken {
    fn drop(&mut self) {
        self.registry.release(self.id);
    }
}

/// What a background read publishes when the service database's mutex is
/// poisoned.
const POISONED_DATABASE: &str = "the service database's mutex is poisoned";

/// A background read of the row as the read it publishes: one that panicked
/// is a failed read, so it warns and is retried like one.
fn joined_read(
    joined: Result<Result<Option<ActivationSealRecord>, String>, tokio::task::JoinError>,
) -> Result<Option<ActivationSealRecord>, String> {
    joined.unwrap_or_else(|error| Err(format!("the activation seal read panicked: {error}")))
}

/// Counts one node-local artifact producer as in flight until dropped, on
/// success, error, cancellation or unwinding alike
/// ([`ActivationSeal::admit_writer`]).
#[must_use = "dropping the token ends the producer's in-flight count"]
#[derive(Debug)]
pub(crate) struct ArtifactProducerToken {
    _in_flight: ActivationInFlightToken,
}

#[cfg(test)]
mod tests;
