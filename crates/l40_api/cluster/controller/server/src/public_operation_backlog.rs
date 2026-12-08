//! Reports the public operations queued and running, and how long the oldest
//! queued one has waited, as the `operations.backlog.*` gauges
//! (`crate::metrics::operations`).
//!
//! Read-only, and independent of the dispatcher that drains the queue: it
//! runs with the dispatcher off, when the backlog only grows. It runs on the
//! elected leader only (`run_reconcilers`), beside the dispatcher and the
//! retention loop, so one replica reads the census at a time. After a leader
//! change both leaders' last values can still be queried, so combine
//! replicas with `max` (see `docs/observability.md`).

use std::time::Duration;

use crate::metrics::operations::{self as metrics, Backlog};
use pplx_space_public_api::OperationKind;
use pplx_space_public_operation_engine::public_operations::{
    ApiProduct, BacklogState, PublicOperationBacklogGroup, PublicOperationStore,
};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

/// Often enough to watch a ramp drain, and one grouped read of the active
/// rows per tick.
const TICK: Duration = Duration::from_secs(15);

pub(crate) async fn run(store: PublicOperationStore, shutdown_token: CancellationToken) {
    tracing::info!(
        tick_secs = TICK.as_secs(),
        "starting public-operation backlog census"
    );
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                // A failed read emits nothing, so the gauges are not zeroed
                // by a database error.
                match store.backlog().await {
                    Ok(groups) => emit(&census(&groups)),
                    Err(error) => {
                        tracing::warn!(error = %error, "public-operation backlog census read failed");
                    }
                }
            }
            _ = shutdown_token.cancelled() => {
                tracing::info!("public-operation backlog census stopping");
                return;
            }
        }
    }
}

/// The backlog of every known product and kind, zeros included, and the
/// total over every group read.
#[derive(Debug, PartialEq)]
struct Census {
    by_kind: Vec<(ApiProduct, OperationKind, Backlog)>,
    total: Backlog,
}

fn census(groups: &[PublicOperationBacklogGroup]) -> Census {
    let mut by_kind: Vec<(ApiProduct, OperationKind, Backlog)> = ApiProduct::ALL
        .into_iter()
        .flat_map(|product| {
            OperationKind::ALL
                .iter()
                .map(move |kind| (product, *kind, Backlog::default()))
        })
        .collect();
    let mut total = Backlog::default();
    for group in groups {
        add(&mut total, group);
        // A product or kind this build does not know counts in the total
        // only, so its value never becomes a tag.
        if let (Some(product), Some(kind)) = (group.api_product, group.kind)
            && let Some((_, _, backlog)) = by_kind
                .iter_mut()
                .find(|(p, k, _)| *p == product && *k == kind)
        {
            add(backlog, group);
        }
    }
    Census { by_kind, total }
}

fn add(backlog: &mut Backlog, group: &PublicOperationBacklogGroup) {
    match group.state {
        BacklogState::Queued => {
            backlog.queued += group.operations;
            backlog.oldest_queued_age = backlog.oldest_queued_age.max(Some(group.oldest_age));
        }
        BacklogState::Running => backlog.running += group.operations,
    }
}

fn emit(census: &Census) {
    for (product, kind, backlog) in &census.by_kind {
        metrics::backlog(product.as_str(), kind.as_str(), *backlog);
    }
    metrics::backlog_total(census.total);
}

#[cfg(test)]
mod tests;
