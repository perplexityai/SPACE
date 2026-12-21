SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse rollback while any active migration claim exists (active_sandbox_id IS
-- NOT NULL, equivalently settled_at IS NULL). Dropping active claims would
-- remove exclusive fencing while a sandbox migration is still in flight.
-- Image-only rollbacks run no down migration and keep this table and its
-- claim_generation history intact.
DO $$
DECLARE
    active_count BIGINT;
    sample_sandbox UUID;
BEGIN
    SELECT
        COUNT(*),
        MIN(active_sandbox_id::text)::uuid
    INTO active_count, sample_sandbox
    FROM sandbox_migration_claims
    WHERE active_sandbox_id IS NOT NULL;

    IF active_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop sandbox_migration_claims while % active migration claim(s) exist (sample sandbox %); complete or safely cancel those claims while the build that reads this table is deployed',
            active_count,
            sample_sandbox
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- DROP TABLE removes the foreign key's internal triggers on sandboxes under
-- ACCESS EXCLUSIVE, and ALTER TABLE snapshots DROP COLUMN requires ACCESS
-- EXCLUSIVE on snapshots. Lock in FK-safe order (sandboxes -> snapshots ->
-- sandbox_migration_claims) so concurrent transactions touching sandboxes and
-- snapshots or deleting sandboxes cannot deadlock on lock order. Re-check
-- under READ COMMITTED after locking so an active claim committed while
-- waiting on the lock is still refused before dropping either the table or
-- snapshots.migration_claim_nonce.
LOCK TABLE sandboxes, snapshots, sandbox_migration_claims IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    active_count BIGINT;
    sample_sandbox UUID;
BEGIN
    SELECT
        COUNT(*),
        MIN(active_sandbox_id::text)::uuid
    INTO active_count, sample_sandbox
    FROM sandbox_migration_claims
    WHERE active_sandbox_id IS NOT NULL;

    IF active_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop sandbox_migration_claims while % active migration claim(s) exist (sample sandbox %); complete or safely cancel those claims while the build that reads this table is deployed',
            active_count,
            sample_sandbox
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE sandbox_migration_claims;

ALTER TABLE snapshots
    DROP COLUMN migration_claim_nonce;
