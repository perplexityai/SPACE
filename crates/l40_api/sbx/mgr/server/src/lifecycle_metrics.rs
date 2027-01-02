use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pplx_space_execution_spec::{RuntimeKind, RuntimeVersion};
use tokio_util::sync::CancellationToken;

use crate::db::{PausedSandbox, SandboxStatusCount};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(60);

/// A `sandbox.worker.lifecycle.status_count` series: a stored lifecycle, the
/// cleanup state over it (`none` when no cleanup owns the rows) and the
/// recorded runtime.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct StatusBucket {
    state: String,
    cleanup_state: String,
    runtime: Option<RuntimeKind>,
    runtime_version: Option<RuntimeVersion>,
}

impl StatusBucket {
    fn of(count: &SandboxStatusCount) -> Self {
        Self {
            state: count.state.as_str().to_owned(),
            cleanup_state: count.cleanup_state.unwrap_or("none").to_owned(),
            runtime: count.runtime,
            runtime_version: count.runtime_version.clone(),
        }
    }
}

/// Emits the series and zeroes, once, each series that disappeared since the
/// previous sample.
#[derive(Default)]
struct StatusGaugeSampler {
    previous_buckets: BTreeSet<StatusBucket>,
}

impl StatusGaugeSampler {
    fn emit_sample(
        &mut self,
        counts: &[SandboxStatusCount],
        mut emit: impl FnMut(&StatusBucket, u64),
    ) {
        let current = counts.iter().map(StatusBucket::of).collect::<BTreeSet<_>>();

        for count in counts {
            emit(&StatusBucket::of(count), count.count);
        }
        for bucket in self.previous_buckets.difference(&current) {
            emit(bucket, 0);
        }

        self.previous_buckets = current;
    }
}

const HOUR: u64 = 60 * 60;

/// Upper bound (exclusive) in seconds and tag value of each paused-age bucket;
/// `gte_72h` takes everything older and `unknown` rows without a usable stamp.
const AGE_BUCKETS: [(u64, &str); 6] = [
    (HOUR, "lt_1h"),
    (6 * HOUR, "1_6h"),
    (12 * HOUR, "6_12h"),
    (24 * HOUR, "12_24h"),
    (48 * HOUR, "24_48h"),
    (72 * HOUR, "48_72h"),
];
const OLDEST_BUCKET: &str = "gte_72h";
const UNKNOWN_BUCKET: &str = "unknown";

fn age_bucket(age_seconds: u64) -> &'static str {
    AGE_BUCKETS
        .iter()
        .find(|(upper, _)| age_seconds < *upper)
        .map_or(OLDEST_BUCKET, |(_, label)| label)
}

type RuntimeTags = (Option<RuntimeKind>, Option<RuntimeVersion>);

#[derive(Default)]
struct PausedAges {
    buckets: BTreeMap<&'static str, u64>,
    oldest_seconds: u64,
}

#[derive(Debug, PartialEq)]
enum PausedSeries<'a> {
    Count {
        runtime: &'a RuntimeTags,
        age_bucket: &'static str,
        count: u64,
    },
    Oldest {
        runtime: &'a RuntimeTags,
        seconds: u64,
    },
}

/// Emits every age bucket of each runtime that has paused rows, and zeroes,
/// once, the series of a runtime that no longer has any.
#[derive(Default)]
struct PausedAgeSampler {
    previous_runtimes: BTreeSet<RuntimeTags>,
}

impl PausedAgeSampler {
    fn emit_sample(
        &mut self,
        rows: &[PausedSandbox],
        now: u64,
        mut emit: impl FnMut(PausedSeries<'_>),
    ) {
        let mut current = BTreeMap::<RuntimeTags, PausedAges>::new();
        for row in rows {
            let ages = current
                .entry((row.runtime, row.runtime_version.clone()))
                .or_default();
            // A stamp ahead of a stepped-back clock reads as just entered.
            let age = row.entered_at.map(|entered| now.saturating_sub(entered));
            *ages
                .buckets
                .entry(age.map_or(UNKNOWN_BUCKET, age_bucket))
                .or_default() += 1;
            ages.oldest_seconds = ages.oldest_seconds.max(age.unwrap_or(0));
        }

        let empty = PausedAges::default();
        let vanished = self
            .previous_runtimes
            .iter()
            .filter(|runtime| !current.contains_key(*runtime))
            .map(|runtime| (runtime, &empty));
        for (runtime, ages) in current.iter().chain(vanished) {
            let labels = AGE_BUCKETS
                .iter()
                .map(|(_, label)| *label)
                .chain([OLDEST_BUCKET, UNKNOWN_BUCKET]);
            for age_bucket in labels {
                emit(PausedSeries::Count {
                    runtime,
                    age_bucket,
                    count: ages.buckets.get(age_bucket).copied().unwrap_or(0),
                });
            }
            emit(PausedSeries::Oldest {
                runtime,
                seconds: ages.oldest_seconds,
            });
        }

        self.previous_runtimes = current.into_keys().collect();
    }
}

fn emit_paused_series(series: PausedSeries<'_>) {
    match series {
        PausedSeries::Count {
            runtime: (runtime, version),
            age_bucket,
            count,
        } => crate::metrics::sandbox::worker::lifecycle_paused_age_count(
            count,
            age_bucket,
            *runtime,
            version.as_ref(),
        ),
        PausedSeries::Oldest {
            runtime: (runtime, version),
            seconds,
        } => crate::metrics::sandbox::worker::lifecycle_paused_oldest_age_seconds(
            seconds,
            *runtime,
            version.as_ref(),
        ),
    }
}

pub(crate) async fn run(db: crate::db::SharedConnection, shutdown_token: CancellationToken) {
    let mut sampler = StatusGaugeSampler::default();
    let mut paused_sampler = PausedAgeSampler::default();
    let mut interval = tokio::time::interval(SAMPLE_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = shutdown_token.cancelled() => return,
            _ = interval.tick() => {}
        }

        let (counts, paused) = {
            let db = match db.lock() {
                Ok(db) => db,
                Err(error) => {
                    tracing::warn!(%error, "failed to lock sandbox database for lifecycle metrics");
                    continue;
                }
            };
            (
                crate::db::read::counts(&db, crate::db::read::ByStatus),
                crate::db::scan::paused_sandboxes(&db),
            )
        };
        match counts {
            Ok(counts) => sampler.emit_sample(&counts, |bucket, count| {
                crate::metrics::sandbox::worker::lifecycle_status_count(
                    count,
                    &bucket.state,
                    &bucket.cleanup_state,
                    bucket.runtime,
                    bucket.runtime_version.as_ref(),
                );
            }),
            Err(error) => {
                tracing::warn!(%error, "failed to sample durable sandbox status counts");
            }
        }
        match paused {
            Ok(rows) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_secs());
                paused_sampler.emit_sample(&rows, now, emit_paused_series);
            }
            Err(error) => {
                tracing::warn!(%error, "failed to sample paused sandbox ages");
            }
        }
    }
}

#[cfg(test)]
mod tests;
