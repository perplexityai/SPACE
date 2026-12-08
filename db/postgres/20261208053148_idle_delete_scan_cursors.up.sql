SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Where the cluster controller's idle-delete scan stands in its walk over
-- suspended sandboxes in (lifecycle_changed_at, id) order, one row per
-- substrate, so a restart or a new leader resumes from it. A missing row means
-- the walk starts from the oldest. sandbox_id carries no foreign key: the
-- position stays a valid keyset bound after that sandbox is deleted.
CREATE TABLE idle_delete_scan_cursors (
    managed_by TEXT NOT NULL,
    lifecycle_changed_at TIMESTAMPTZ NOT NULL,
    sandbox_id UUID NOT NULL,
    CONSTRAINT idle_delete_scan_cursors_pkey PRIMARY KEY (managed_by)
);
