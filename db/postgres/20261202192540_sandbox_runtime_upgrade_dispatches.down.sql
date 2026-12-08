SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse rollback while any unsettled dispatch row (settled_at IS NULL) or
-- unpaid stay-stopped disk backup debt (disk_backup_owed) exists. Dropping an
-- unsettled row would let takeover restore plainly from a retired checkpoint
-- or place a second upgrade while the worker attempt may still run; dropping
-- disk_backup_owed would discard the record that the upgraded local disk has
-- no matching durable backup yet. Image-only rollbacks keep this table and
-- fence_epoch intact.
DO $$
DECLARE
    unsettled_count BIGINT;
    backup_owed_count BIGINT;
    sample_sandbox UUID;
BEGIN
    SELECT
        COUNT(*) FILTER (WHERE settled_at IS NULL),
        COUNT(*) FILTER (WHERE disk_backup_owed),
        MIN(sandbox_id::text)::uuid
    INTO unsettled_count, backup_owed_count, sample_sandbox
    FROM sandbox_runtime_upgrade_dispatches
    WHERE settled_at IS NULL OR disk_backup_owed;

    IF unsettled_count > 0 OR backup_owed_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop sandbox_runtime_upgrade_dispatches while % unsettled and % backup-owed dispatch row(s) exist (sample sandbox %); settle, back up, or delete those sandboxes while the build that reads this table is deployed',
            unsettled_count,
            backup_owed_count,
            sample_sandbox
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- DROP TABLE removes the foreign key's internal triggers on sandboxes under
-- ACCESS EXCLUSIVE. Acquire ACCESS EXCLUSIVE on sandboxes before
-- sandbox_runtime_upgrade_dispatches so concurrent SELECT ... FOR UPDATE +
-- DELETE FROM sandboxes -> ON DELETE CASCADE cannot deadlock on lock order or
-- lock upgrade. Re-check under READ COMMITTED after locking so any write that
-- committed while waiting on the lock is still refused.
LOCK TABLE sandboxes, sandbox_runtime_upgrade_dispatches IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    unsettled_count BIGINT;
    backup_owed_count BIGINT;
    sample_sandbox UUID;
BEGIN
    SELECT
        COUNT(*) FILTER (WHERE settled_at IS NULL),
        COUNT(*) FILTER (WHERE disk_backup_owed),
        MIN(sandbox_id::text)::uuid
    INTO unsettled_count, backup_owed_count, sample_sandbox
    FROM sandbox_runtime_upgrade_dispatches
    WHERE settled_at IS NULL OR disk_backup_owed;

    IF unsettled_count > 0 OR backup_owed_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop sandbox_runtime_upgrade_dispatches while % unsettled and % backup-owed dispatch row(s) exist (sample sandbox %); settle, back up, or delete those sandboxes while the build that reads this table is deployed',
            unsettled_count,
            backup_owed_count,
            sample_sandbox
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE sandbox_runtime_upgrade_dispatches;
