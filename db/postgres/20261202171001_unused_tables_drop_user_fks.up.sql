SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Drop the foreign keys into `users` from tables that later migrations drop. No
-- code reads or writes those tables, but deletes reach them through foreign
-- keys, so a session can hold a lock on one while it waits for `users`.
-- Dropping a key takes ACCESS EXCLUSIVE on both tables. So take `users` first,
-- waiting at most 200ms while its queries queue behind this lock, and then the
-- referencing tables with NOWAIT: this migration never waits while it holds
-- `users`, so it can't deadlock, and the one 200ms wait bounds the stall. A
-- lock timeout and a NOWAIT refusal ("could not obtain lock") both raise 55P03,
-- which the migrator retries. The statements then change only the catalog, so
-- `users` stays locked briefly. The table drops that follow lock nothing but
-- the dropped table.
LOCK TABLE users IN ACCESS EXCLUSIVE MODE;
LOCK TABLE user_credentials IN ACCESS EXCLUSIVE MODE NOWAIT;
-- squawk-ignore ban-drop-constraint
ALTER TABLE user_credentials DROP CONSTRAINT user_credentials_user_id_fkey;
