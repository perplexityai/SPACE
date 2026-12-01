-- Roll back readers and writers first. Do not drop live recovery pointers.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE public.sandboxes
    DROP CONSTRAINT sandboxes_recovery_snapshot_id_fkey,
    DROP COLUMN recovery_snapshot_id;
