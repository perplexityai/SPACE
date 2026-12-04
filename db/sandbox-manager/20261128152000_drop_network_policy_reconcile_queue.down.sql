-- Recreate the table as the baseline creates it.
CREATE TABLE network_policy_reconcile_queue (
    sandbox_id   TEXT PRIMARY KEY,
    requested_at TEXT NOT NULL,
    updated_at   TEXT NOT NULL
);
