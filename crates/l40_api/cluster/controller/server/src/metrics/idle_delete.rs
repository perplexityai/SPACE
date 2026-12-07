use pplx_space_metrics_emit::counter;

pub fn scanned(count: u64) {
    if count == 0 {
        return;
    }
    counter("idle_delete.scanned", count, &[]);
}

pub fn due(count: u64) {
    if count == 0 {
        return;
    }
    counter("idle_delete.due", count, &[]);
}

pub fn enqueued(count: u64) {
    if count == 0 {
        return;
    }
    counter("idle_delete.enqueued", count, &[]);
}

pub fn errors(count: u64) {
    if count == 0 {
        return;
    }
    counter("idle_delete.errors", count, &[]);
}
