SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Restore the foreign keys into `users`. The tables are empty: a later
-- migration's down re-created them, so each check validates no rows. Re-adding
-- a key takes SHARE ROW EXCLUSIVE on both tables, which blocks their writers.
-- So take `users` first, waiting at most 200ms, then the re-created tables with
-- NOWAIT, as the up does: a key another down already restored can cascade into
-- one of them. A down is not retried: if a lock times out or is refused, run it
-- again.
LOCK TABLE users IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE user_credentials IN SHARE ROW EXCLUSIVE MODE NOWAIT;
-- squawk-ignore adding-foreign-key-constraint
ALTER TABLE user_credentials ADD CONSTRAINT user_credentials_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;
