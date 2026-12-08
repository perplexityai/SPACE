SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Restore the foreign keys into `org_master_keys`. The tables are empty: a
-- later migration's down re-created them, so each check validates no rows. Re-
-- adding a key takes SHARE ROW EXCLUSIVE on both tables, which blocks their
-- writers. So take `org_master_keys` first, waiting at most 200ms, then the re-
-- created tables with NOWAIT, as the up does: a key another down already
-- restored can cascade into one of them. A down is not retried: if a lock times
-- out or is refused, run it again.
LOCK TABLE org_master_keys IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE sandbox_encrypted_fields IN SHARE ROW EXCLUSIVE MODE NOWAIT;
-- squawk-ignore adding-foreign-key-constraint
ALTER TABLE sandbox_encrypted_fields ADD CONSTRAINT sandbox_encrypted_fields_master_key_id_org_id_fkey FOREIGN KEY (master_key_id, org_id) REFERENCES public.org_master_keys(id, org_id) ON DELETE RESTRICT;
