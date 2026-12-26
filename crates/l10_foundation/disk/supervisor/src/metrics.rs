//! The metrics that the crate records.

use pplx_space_metrics_emit::counter;
use uuid::Uuid;

/// The count of failed flushes that a volume's record may not say.
pub(crate) const UNRECORDED: &str = "disk.supervisor.flush_failure.unrecorded";

/// The count of volume trees that a start found and kept.
pub(crate) const TREE_KEPT: &str = "disk.supervisor.tree.kept";

/// One tree that stays until a recovery or a deletion frees it.
pub(crate) fn tree_kept() {
    counter(TREE_KEPT, 1, &[]);
}

/// Says that the record of `volume` may not say a failed flush: one ERROR
/// line and one count.
pub(crate) fn unrecorded(volume: Uuid, what: &'static str) {
    tracing::error!(%volume, "{what}");
    counter(UNRECORDED, 1, &[]);
}
