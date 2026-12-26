SET LOCAL lock_timeout = '200ms';
-- Well inside the migration Job's 30-minute deadline, so a slow scan fails
-- with a reported `57014` instead of the Job dying silently.
SET LOCAL statement_timeout = '10min';

-- Validate the key that the previous migration added NOT VALID: read every
-- volume once and check that the sandbox it is bound to has its row. New and
-- changed rows are checked since the key was added; after this scan the key
-- holds for every row and the catalog says so, so that a key that reads NOT
-- VALID is a migration that did not finish. Nothing calls the store's verbs
-- that write bound_sandbox_id yet, so no volume is bound and the scan has no
-- row to check. A volume that is bound to a sandbox with no row fails this
-- file with a foreign key violation (23503): it changes nothing and leaves
-- the key NOT VALID. Free that volume and run the file again.
--
-- Validating takes SHARE UPDATE EXCLUSIVE on `volumes` and ROW SHARE on
-- `sandboxes`. Neither blocks a read or a write of a row: they conflict with
-- a schema change and, on `volumes`, with a vacuum. The statement alone
-- would take `volumes` first and then wait for `sandboxes`. So take
-- `sandboxes` first, as the migration that added the key does, waiting at
-- most 200ms, and then `volumes` with NOWAIT: this file never waits while it
-- holds a lock (see db/README.md). A lock timeout and a NOWAIT refusal
-- ("could not obtain lock") both raise 55P03, which the migrator retries.
LOCK TABLE sandboxes IN ROW SHARE MODE;
LOCK TABLE volumes IN SHARE UPDATE EXCLUSIVE MODE NOWAIT;
ALTER TABLE volumes VALIDATE CONSTRAINT volumes_bound_sandbox_id_fkey;
