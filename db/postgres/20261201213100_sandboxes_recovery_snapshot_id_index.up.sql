-- no-transaction
-- squawk-disable-assume-in-transaction
-- Index reverse FK lookups without blocking sandbox writes. A failed
-- concurrent build can leave an invalid index; drop it before retrying.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_sandboxes_recovery_snapshot_id
    ON public.sandboxes (recovery_snapshot_id);
