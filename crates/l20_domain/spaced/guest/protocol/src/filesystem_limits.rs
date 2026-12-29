//! Per-daemon payload budgets, independent of worker and retry-record counts.
// Eight requests leave room for decoder/transport buffers alongside the 4 MiB
// public message cap. Admission is held through execution cleanup, not just
// through the caller's lifetime. Metadata/watch/process RPCs use other budgets.
pub const PAYLOAD_SLOTS: usize = 8;
// Repeated protobuf entries amplify decoded heap beyond wire bytes. Charge a
// batch four slots (at most two batches), including during decoding and cleanup.
pub const BATCH_REQUEST_WEIGHT: u32 = 4;
pub const PAYLOAD_METHODS: &[(&str, u32)] = &[
    ("Write", 1),
    ("WriteBatch", BATCH_REQUEST_WEIGHT),
    ("Rename", 1),
];
pub const MAX_MESSAGE_BYTES: usize = crate::process_limits::MAX_MESSAGE_BYTES;
pub const WRITE_CHUNK_BYTES: usize = 64 * 1024;
pub const WRITE_BUFFER_FRAMES: usize = 2;
// What a host relays from one listing or walk. A guest walk stops within it
// and reports truncation; a listing that exceeds it fails.
pub const MAX_LIST_ENTRIES: usize = 10_000;
pub const MAX_LIST_METADATA_BYTES: usize = 4 * 1024 * 1024;
// Entries one walk may examine, matched or not.
pub const MAX_WALK_SCANNED: u32 = 200_000;
