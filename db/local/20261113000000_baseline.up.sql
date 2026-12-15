CREATE TABLE local_sandboxes (
    sandbox_id TEXT PRIMARY KEY NOT NULL,
    template TEXT NOT NULL,
    runtime TEXT NOT NULL,
    state TEXT NOT NULL
);
CREATE TABLE local_operations (
    operation_id TEXT PRIMARY KEY NOT NULL,
    sandbox_id TEXT NOT NULL REFERENCES local_sandboxes(sandbox_id),
    kind TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL,
    state TEXT NOT NULL,
    error TEXT,
    UNIQUE (kind, idempotency_key)
);
