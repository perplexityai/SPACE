SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- A volume is bound only to a sandbox that has its row, and a sandbox row is
-- not removed while a volume is bound to it. The key has no ON DELETE action:
-- a volume in use is never deleted or freed by a cascade. The statement that
-- removes a sandbox row first ends the volumes that are bound to it, in the
-- same transaction; one that does not fails with a foreign key violation
-- (23503) and removes nothing.
--
-- NOT VALID so that adding the key does not scan volumes; every insert and
-- every update of bound_sandbox_id is checked from now on, and so is every
-- delete of a sandbox row. Nothing calls the store's verbs that write
-- bound_sandbox_id yet, so every existing row has NULL there, which the key
-- accepts. The next migration validates the key, under locks that block no
-- write.
--
-- Adding the key takes SHARE ROW EXCLUSIVE on both tables, which blocks their
-- writers; it does not conflict with the FOR KEY SHARE that a write of a
-- referencing row takes on its sandbox. So take `sandboxes` first, waiting at
-- most 200ms while its writes queue behind this lock, and then `volumes` with
-- NOWAIT: this migration never waits while it holds `sandboxes`, so it can't
-- deadlock with a statement that removes a sandbox row and then reads
-- `volumes` for the key, and the one 200ms wait bounds the stall. A lock
-- timeout and a NOWAIT refusal ("could not obtain lock") both raise 55P03,
-- which the migrator retries. The statement then changes only the catalog, so
-- both tables stay locked briefly.
LOCK TABLE sandboxes IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE volumes IN SHARE ROW EXCLUSIVE MODE NOWAIT;
ALTER TABLE volumes
    ADD CONSTRAINT volumes_bound_sandbox_id_fkey
        FOREIGN KEY (bound_sandbox_id) REFERENCES sandboxes (id)
        NOT VALID;
