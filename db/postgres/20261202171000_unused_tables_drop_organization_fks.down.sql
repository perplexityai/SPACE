SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Restore the foreign keys into `organizations`. The tables are empty: a later
-- migration's down re-created them, so each check validates no rows. Re-adding
-- a key takes SHARE ROW EXCLUSIVE on both tables, which blocks their writers.
-- So take `organizations` first, waiting at most 200ms, then the re-created
-- tables with NOWAIT, as the up does: a key another down already restored can
-- cascade into one of them. A down is not retried: if a lock times out or is
-- refused, run it again.
LOCK TABLE organizations IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE org_credentials, user_credentials IN SHARE ROW EXCLUSIVE MODE NOWAIT;
-- squawk-ignore adding-foreign-key-constraint
ALTER TABLE org_credentials ADD CONSTRAINT org_credentials_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id) ON DELETE CASCADE;
-- squawk-ignore adding-foreign-key-constraint
ALTER TABLE user_credentials ADD CONSTRAINT user_credentials_org_id_fkey FOREIGN KEY (org_id) REFERENCES public.organizations(id) ON DELETE CASCADE;
