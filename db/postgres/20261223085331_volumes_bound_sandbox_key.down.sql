SET LOCAL lock_timeout = '200ms';
SET LOCAL statement_timeout = '5s';

-- Roll back the release that relies on the key before removing it: without
-- it a sandbox row can be removed while a volume is bound to it. Removing the
-- key loses no row and no value.
--
-- Dropping a key takes ACCESS EXCLUSIVE on both tables. So take `sandboxes`
-- first, waiting at most 200ms while its queries queue behind this lock, and
-- then `volumes` with NOWAIT, as the up does. A down is not retried: if a lock
-- times out or is refused, run it again.
LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE;
LOCK TABLE volumes IN ACCESS EXCLUSIVE MODE NOWAIT;
-- squawk-ignore ban-drop-constraint
ALTER TABLE volumes DROP CONSTRAINT volumes_bound_sandbox_id_fkey;
