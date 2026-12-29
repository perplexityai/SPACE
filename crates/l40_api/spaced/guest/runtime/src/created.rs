//! Processes that CreateProcess recorded, until each is published as a
//! process or its record is forgotten. A record is the only authority to
//! launch its process: the guest issues its ID, a start takes it once, and
//! what became of it stays readable for a while after it closes.
//!
//! The platform keeps this beside its process registry and publishes a
//! launched process there before it calls [`Launch::published`], so an ID is
//! always found in one of the two.
use pplx_space_spaced_guest_protocol::proto::operations::{
    CreateProcessRequest, InspectProcessResponse, ProcessState, StartRequest,
};
use prost::Message as _;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use tonic::Status;

// These windows are measured on the monotonic clock. Whether time the
// machine spends suspended counts toward them depends on the platform.

/// How long a created process waits for its start.
pub const START_WAIT: Duration = Duration::from_secs(15 * 60);
/// How long a closed record still says why it closed, counted from when it
/// closed. An unstarted record closes when its wait ends, read or not.
pub const CLOSED_RETENTION: Duration = Duration::from_secs(15 * 60);
const WAITING_LIMIT: usize = 128;
// Encoded bytes of the requests that wait. One request can be 4 MiB.
const WAITING_BYTES_LIMIT: usize = 16 * 1024 * 1024;
const CLOSED_LIMIT: usize = 1_024;

enum State {
    Waiting(Box<StartRequest>, usize),
    Starting { kill_requested: bool },
    Closed(ProcessState),
}

struct Record {
    state: State,
    /// When a waiting record expires, or a closed one is forgotten.
    deadline: Instant,
}

impl Record {
    fn closed(state: ProcessState, now: Instant) -> Self {
        Self {
            state: State::Closed(state),
            deadline: now + CLOSED_RETENTION,
        }
    }
}

#[derive(Default)]
pub struct Created {
    records: HashMap<String, Record>,
}

/// A created process on its way to launch. Dropping it closes the record
/// with what is known: refused before the command was spawned, aborted after.
#[must_use]
pub struct Launch {
    created: Arc<Mutex<Created>>,
    id: String,
    spawned: bool,
    /// The record already says how this launch ended.
    settled: bool,
}

/// The process a create request describes.
pub fn process(request: CreateProcessRequest) -> Result<StartRequest, Status> {
    let process = request
        .process
        .ok_or_else(|| Status::invalid_argument("process is required"))?;
    if process.process_id.is_some() || process.idempotency_key.is_some() {
        return Err(Status::invalid_argument(
            "a created process takes its identity from the guest: leave process_id and idempotency_key unset",
        ));
    }
    Ok(process)
}

pub fn lock(created: &Mutex<Created>) -> MutexGuard<'_, Created> {
    created
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Created {
    fn prune(&mut self, now: Instant) {
        for record in self.records.values_mut() {
            if matches!(record.state, State::Waiting(..)) && now >= record.deadline {
                *record = Record::closed(ProcessState::Expired, record.deadline);
            }
        }
        let closed = |record: &Record| matches!(record.state, State::Closed(_));
        self.records
            .retain(|_, record| !(closed(record) && now >= record.deadline));
        while self.records.values().filter(|r| closed(r)).count() > CLOSED_LIMIT {
            let oldest = self
                .records
                .iter()
                .filter(|(_, record)| closed(record))
                .min_by_key(|(_, record)| record.deadline)
                .map(|(id, _)| id.clone());
            let Some(oldest) = oldest else { break };
            self.records.remove(&oldest);
        }
    }

    /// Records `request` under `id`, which the platform has just minted.
    pub fn create(
        &mut self,
        id: String,
        request: StartRequest,
        now: Instant,
    ) -> Result<(), Status> {
        self.prune(now);
        let bytes = request.encoded_len();
        let (count, held) =
            self.records
                .values()
                .fold((0, 0), |(count, held), record| match record.state {
                    State::Waiting(_, bytes) => (count + 1, held + bytes),
                    _ => (count, held),
                });
        if count >= WAITING_LIMIT || held + bytes > WAITING_BYTES_LIMIT {
            return Err(Status::resource_exhausted(
                "too many created processes wait for their start",
            ));
        }
        self.records.insert(
            id,
            Record {
                state: State::Waiting(Box::new(request), bytes),
                deadline: now + START_WAIT,
            },
        );
        Ok(())
    }

    /// Whether an agent restart would lose a record: a process that can
    /// still start, or what became of one that a caller may yet ask.
    pub fn has_records(&mut self, now: Instant) -> bool {
        self.prune(now);
        !self.records.is_empty()
    }

    /// What the record of `id` says. `None`: there is no record, so the ID
    /// may name a published process.
    pub fn inspect(&mut self, id: &str, now: Instant) -> Option<InspectProcessResponse> {
        self.prune(now);
        let (state, kill_requested) = match self.records.get(id)?.state {
            State::Waiting(..) => (ProcessState::Created, false),
            State::Starting { kill_requested } => (ProcessState::Starting, kill_requested),
            State::Closed(state) => (state, false),
        };
        Some(InspectProcessResponse {
            state: state as i32,
            kill_requested,
            ..Default::default()
        })
    }

    /// Takes a kill for `id`: a waiting record is cancelled and a starting
    /// one remembers it for [`Launch::dispatched`] or [`Launch::published`].
    /// `Ok(false)`: there is no record, so the ID may name a published
    /// process. An aborted record refuses the kill: its command may still
    /// run, and nothing here can stop it.
    pub fn kill(&mut self, id: &str, now: Instant) -> Result<bool, Status> {
        self.prune(now);
        let Some(record) = self.records.get_mut(id) else {
            return Ok(false);
        };
        match &mut record.state {
            State::Waiting(..) => *record = Record::closed(ProcessState::Cancelled, now),
            State::Starting { kill_requested } => *kill_requested = true,
            State::Closed(ProcessState::Aborted) => {
                return Err(Status::failed_precondition(
                    "the created process was aborted while it started: its command may still run, and the guest cannot signal it",
                ));
            }
            State::Closed(_) => {}
        }
        Ok(true)
    }
}

impl Launch {
    /// Takes the record of `id` for launch.
    pub fn begin(
        created: &Arc<Mutex<Created>>,
        id: &str,
        now: Instant,
    ) -> Result<(StartRequest, Self), Status> {
        let mut records = lock(created);
        records.prune(now);
        let record = records
            .records
            .get_mut(id)
            .ok_or_else(|| Status::not_found("process not found"))?;
        let starting = State::Starting {
            kill_requested: false,
        };
        let request = match std::mem::replace(&mut record.state, starting) {
            State::Waiting(request, _) => *request,
            state @ State::Starting { .. } => {
                record.state = state;
                return Err(Status::unavailable(
                    "the created process is starting; retry",
                ));
            }
            state @ State::Closed(_) => {
                record.state = state;
                return Err(Status::failed_precondition(
                    "the created process is closed; inspect it for the reason",
                ));
            }
        };
        Ok((
            request,
            Self {
                created: Arc::clone(created),
                id: id.to_owned(),
                spawned: false,
                settled: false,
            },
        ))
    }

    /// Call before handing the command to the operating system, from where
    /// it may run. `false`: a kill came first, so the record is cancelled
    /// and the command must not be spawned.
    pub fn dispatched(&mut self) -> bool {
        let mut records = lock(&self.created);
        let killed = records.records.get_mut(&self.id).filter(|record| {
            matches!(
                record.state,
                State::Starting {
                    kill_requested: true
                }
            )
        });
        match killed {
            Some(record) => {
                *record = Record::closed(ProcessState::Cancelled, Instant::now());
                self.settled = true;
            }
            None => self.spawned = true,
        }
        self.spawned
    }

    /// The operating system refused the command: it did not run.
    pub fn refused(&mut self) {
        self.spawned = false;
    }

    /// The platform registry now answers for the ID. Returns whether a kill
    /// arrived while the process was starting, for the platform to apply.
    pub fn published(mut self) -> bool {
        self.settled = true;
        let record = lock(&self.created).records.remove(&self.id);
        matches!(
            record.map(|record| record.state),
            Some(State::Starting {
                kill_requested: true
            })
        )
    }
}

impl Drop for Launch {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let state = if self.spawned {
            ProcessState::Aborted
        } else {
            ProcessState::Refused
        };
        if let Some(record) = lock(&self.created).records.get_mut(&self.id) {
            *record = Record::closed(state, Instant::now());
        }
    }
}

#[cfg(test)]
mod tests;
