use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, RandomState};
use std::net::UdpSocket;
use std::ops::Range;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::{dogstatsd_kind, dogstatsd_value};
use crate::sink::{MetricKind, MetricValue};

pub(super) const FLUSH_INTERVAL: Duration = Duration::from_secs(2);
/// The Agent's default `dogstatsd_buffer_size`. A path to the Agent with a
/// smaller MTU than a node-local one would fragment datagrams this size.
pub(super) const MAX_DATAGRAM_BYTES: usize = 8192;
pub(super) const SHARDS: usize = 64;
/// New series plus distribution samples a shard holds before it flushes early.
pub(super) const MAX_PENDING_PER_SHARD: usize = 1024;

pub(super) struct Aggregator {
    prefix: String,
    // `None` only for an empty list, so a lone empty tag still writes `|#`.
    constant_tags: Option<String>,
    shared: Arc<Shared>,
    // Dropping the sender stops the flush thread.
    wake: SyncSender<usize>,
}

struct Shared {
    socket: Arc<UdpSocket>,
    hasher: RandomState,
    shards: Vec<Mutex<Shard>>,
    // Keeps the periodic flush and shutdown from reordering a gauge's values.
    flushing: Mutex<()>,
}

#[derive(Default)]
struct Shard {
    series: HashMap<String, Series>,
    pending: usize,
    closed: bool,
}

struct Series {
    name_len: usize,
    value: Aggregate,
}

enum Aggregate {
    Sum(u64),
    Last(MetricValue),
    Samples(Vec<MetricValue>),
}

enum Update {
    Add(u64),
    Set(MetricValue),
    Push(MetricValue),
}

impl Aggregator {
    pub(super) fn start(
        socket: Arc<UdpSocket>,
        namespace: &str,
        constant_tags: &[String],
        interval: Duration,
    ) -> std::io::Result<Self> {
        let shared = Arc::new(Shared {
            socket,
            hasher: RandomState::new(),
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            flushing: Mutex::new(()),
        });
        let (wake, woken) = sync_channel(SHARDS);
        let flusher = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("dogstatsd-flush".to_string())
            .spawn(move || flusher.run(&woken, interval))?;
        Ok(Self {
            prefix: format!("{namespace}."),
            constant_tags: (!constant_tags.is_empty()).then(|| constant_tags.join(",")),
            shared,
            wake,
        })
    }

    /// Records one event, or returns `false` for the caller to send it directly:
    /// a float counter, or one arriving after shutdown that would be stranded.
    pub(super) fn record(
        &self,
        name: &str,
        kind: MetricKind,
        value: MetricValue,
        tags: &[String],
    ) -> bool {
        let update = match (kind, value) {
            (MetricKind::Counter, MetricValue::Unsigned(count)) => Update::Add(count),
            // A float sum has no exact DogStatsD text, so it takes the direct path.
            (MetricKind::Counter, MetricValue::Float(_)) => return false,
            (MetricKind::Gauge, value) => Update::Set(value),
            (MetricKind::Distribution, value) => Update::Push(value),
        };
        let kind = dogstatsd_kind(kind);
        let constant_tags = self.constant_tags.as_deref();
        // One allocation per event: the key moves into the map on first insert.
        let mut key = String::with_capacity(
            self.prefix.len()
                + name.len()
                + 1
                + kind.len()
                + 2
                + constant_tags.map_or(0, str::len)
                + tags.iter().map(|tag| tag.len() + 1).sum::<usize>(),
        );
        key.push_str(&self.prefix);
        key.push_str(name);
        let name_len = key.len();
        key.push('|');
        key.push_str(kind);
        // The same bytes as the direct path's join of constant, then caller, tags.
        let mut separator = "|#";
        if let Some(constant_tags) = constant_tags {
            key.push_str(separator);
            key.push_str(constant_tags);
            separator = ",";
        }
        for tag in tags {
            key.push_str(separator);
            key.push_str(tag);
            separator = ",";
        }

        let index = self.shared.hasher.hash_one(&key) as usize % SHARDS;
        let Some(shard) = self.shared.shards.get(index) else {
            return false;
        };
        let crossed = {
            let mut shard = lock(shard);
            if shard.closed {
                return false;
            }
            let added = match shard.series.entry(key) {
                Entry::Occupied(entry) => entry.into_mut().value.apply(update),
                Entry::Vacant(entry) => {
                    entry.insert(Series {
                        name_len,
                        value: Aggregate::from(update),
                    });
                    true
                }
            };
            if added {
                shard.pending += 1;
            }
            added && shard.pending == MAX_PENDING_PER_SHARD
        };
        // Outside the lock: waking the flusher can deschedule this thread.
        if crossed {
            let _ = self.wake.try_send(index);
        }
        true
    }

    /// Sends everything held and routes later events to the direct path.
    pub(super) fn shutdown(&self) {
        self.shared.flush(0..SHARDS, true);
    }
}

impl Shared {
    fn run(&self, woken: &Receiver<usize>, interval: Duration) {
        let mut deadline = Instant::now() + interval;
        loop {
            match woken.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(index) => self.flush(index..index + 1, false),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
            // Checked after every wake, so steady early flushes can't starve the rest.
            if Instant::now() >= deadline {
                self.flush(0..SHARDS, false);
                deadline = Instant::now() + interval;
            }
        }
    }

    fn flush(&self, shards: Range<usize>, close: bool) {
        let _flushing = lock(&self.flushing);
        let taken: Vec<_> = self
            .shards
            .get(shards)
            .unwrap_or_default()
            .iter()
            .map(|shard| {
                let mut shard = lock(shard);
                shard.pending = 0;
                shard.closed |= close;
                // Sized for the last window, so request threads don't regrow it.
                let capacity = shard.series.len();
                std::mem::replace(&mut shard.series, HashMap::with_capacity(capacity))
            })
            .collect();

        let mut datagram = String::with_capacity(MAX_DATAGRAM_BYTES);
        let mut line = String::new();
        for (key, series) in taken.iter().flatten() {
            let (name, suffix) = key.split_at(series.name_len);
            let sum;
            let values = match &series.value {
                Aggregate::Sum(total) => {
                    sum = MetricValue::Unsigned(*total);
                    std::slice::from_ref(&sum)
                }
                Aggregate::Last(value) => std::slice::from_ref(value),
                Aggregate::Samples(samples) => samples.as_slice(),
            };
            line.clear();
            line.push_str(name);
            for value in values {
                let text = dogstatsd_value(*value);
                // Split samples across complete lines, never a line across datagrams.
                if line.len() > name.len()
                    && line.len() + 1 + text.len() + suffix.len() > MAX_DATAGRAM_BYTES
                {
                    line.push_str(suffix);
                    self.push_line(&mut datagram, &line);
                    line.clear();
                    line.push_str(name);
                }
                line.push(':');
                line.push_str(&text);
            }
            line.push_str(suffix);
            self.push_line(&mut datagram, &line);
        }
        if !datagram.is_empty() {
            let _ = self.socket.send(datagram.as_bytes());
        }
    }

    // A line longer than the limit gets a datagram of its own, as on the direct path.
    fn push_line(&self, datagram: &mut String, line: &str) {
        if !datagram.is_empty() && datagram.len() + 1 + line.len() > MAX_DATAGRAM_BYTES {
            let _ = self.socket.send(datagram.as_bytes());
            datagram.clear();
        }
        if !datagram.is_empty() {
            datagram.push('\n');
        }
        datagram.push_str(line);
    }
}

impl Aggregate {
    fn from(update: Update) -> Self {
        match update {
            Update::Add(count) => Self::Sum(count),
            Update::Set(value) => Self::Last(value),
            Update::Push(value) => Self::Samples(vec![value]),
        }
    }

    /// Whether the update added a sample the shard must count.
    fn apply(&mut self, update: Update) -> bool {
        match (self, update) {
            (Self::Sum(total), Update::Add(count)) => *total = total.saturating_add(count),
            (Self::Samples(samples), Update::Push(value)) => {
                samples.push(value);
                return true;
            }
            // A gauge keeps the last value; the key's kind keeps the others apart.
            (slot, update) => *slot = Self::from(update),
        }
        false
    }
}

// Shard critical sections run no caller code, so a poisoned map is still whole.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
