SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Restore the foreign keys into `sandboxes`. The tables are empty: a later
-- migration's down re-created them, so each check validates no rows. Re-adding
-- a key takes SHARE ROW EXCLUSIVE on both tables, which blocks their writers.
-- So take `sandboxes` first, waiting at most 200ms, then the re-created tables
-- with NOWAIT, as the up does: a key another down already restored can cascade
-- into one of them. A down is not retried: if a lock times out or is refused,
-- run it again.
LOCK TABLE sandboxes IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE sandbox_encrypted_fields IN SHARE ROW EXCLUSIVE MODE NOWAIT;
-- squawk-ignore adding-foreign-key-constraint
ALTER TABLE sandbox_encrypted_fields ADD CONSTRAINT sandbox_encrypted_fields_sandbox_id_org_id_fkey FOREIGN KEY (sandbox_id, org_id) REFERENCES public.sandboxes(id, org_id) ON DELETE CASCADE;
