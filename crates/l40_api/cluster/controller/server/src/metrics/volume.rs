use pplx_space_metrics_emit::{counter, gauge, tag};

const KIND: &str = "volume";

pub fn expiry_deleted(count: u64) {
    if count == 0 {
        return;
    }
    counter("volume.expiry.deleted", count, &[tag("kind", KIND)]);
}

/// The expired volume rows that are not deleted yet, not every volume row.
pub fn expiry_pending_rows(count: u64) {
    gauge(
        "volume.expiry.pending_rows",
        count as f64,
        &[tag("kind", KIND)],
    );
}
