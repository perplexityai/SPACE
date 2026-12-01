SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Existing sandboxes have no recovery pointer. NOT VALID skips their scan
-- while enforcing the reference on future writes.
ALTER TABLE public.sandboxes
    ADD COLUMN recovery_snapshot_id UUID,
    ADD CONSTRAINT sandboxes_recovery_snapshot_id_fkey
        FOREIGN KEY (recovery_snapshot_id, org_id)
        REFERENCES public.snapshots (id, org_id) ON DELETE NO ACTION NOT VALID;
