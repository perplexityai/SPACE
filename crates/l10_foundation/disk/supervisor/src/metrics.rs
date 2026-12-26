//! The one metric that the crate records.

use pplx_space_metrics_emit::counter;
use uuid::Uuid;

/// The count of failed flushes that a volume's record may not say.
pub(crate) const UNRECORDED: &str = "disk.supervisor.flush_failure.unrecorded";

/// Says that the record of `volume` may not say a failed flush: one ERROR
/// line and one count.
pub(crate) fn unrecorded(volume: Uuid, what: &'static str) {
    tracing::error!(%volume, "{what}");
    counter(UNRECORDED, 1, &[]);
}
