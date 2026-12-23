SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Put the key back as the previous migration left it, NOT VALID, so that
-- rolling back only this migration leaves the catalog in step with the
-- migration history. PostgreSQL has no statement that marks a key as not
-- validated, so one statement drops the key and adds it again: it holds
-- both tables from before the drop to after the add, so no write runs
-- without the key. Every new and changed row stays checked; no row and no
-- value is lost.
--
-- Dropping a key takes ACCESS EXCLUSIVE on both tables. So take `sandboxes`
-- first, waiting at most 200ms while its queries queue behind this lock, and
-- then `volumes` with NOWAIT, as the down of the key does. A down is not
-- retried: if a lock times out or is refused, run it again.
LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE;
LOCK TABLE volumes IN ACCESS EXCLUSIVE MODE NOWAIT;
ALTER TABLE volumes
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT volumes_bound_sandbox_id_fkey,
    ADD CONSTRAINT volumes_bound_sandbox_id_fkey
        FOREIGN KEY (bound_sandbox_id) REFERENCES sandboxes (id)
        NOT VALID;
