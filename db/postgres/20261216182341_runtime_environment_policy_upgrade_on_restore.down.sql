-- Roll back readers and writers of upgrade_on_restore_enabled before removing it.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while the cluster has upgrade on restore enabled: dropping the column
-- would discard that permission, and rolling forward again would restore it as
-- FALSE without anyone deciding to turn it off. Rows with it FALSE carry no
-- permission and may be rolled back.
--
-- Check once before LOCK TABLE so a refusal doesn't block policy reads, then
-- take the lock the drop needs anyway and check again under READ COMMITTED's
-- fresh snapshot (set above even if default_transaction_isolation is stricter),
-- so an enablement can't land between the check and the drop.
DO $$
BEGIN
    IF EXISTS (SELECT 1
                 FROM runtime_environment_policy
                WHERE upgrade_on_restore_enabled) THEN
        RAISE EXCEPTION 'runtime_environment_policy has upgrade_on_restore_enabled '
            'set, and dropping it would discard that permission; roll forward, or '
            'disable upgrade on restore before rolling back this migration';
    END IF;
END;
$$;

LOCK TABLE runtime_environment_policy IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1
                 FROM runtime_environment_policy
                WHERE upgrade_on_restore_enabled) THEN
        RAISE EXCEPTION 'runtime_environment_policy has upgrade_on_restore_enabled '
            'set, and dropping it would discard that permission; roll forward, or '
            'disable upgrade on restore before rolling back this migration';
    END IF;
END;
$$;

-- squawk-ignore ban-drop-column
ALTER TABLE runtime_environment_policy DROP COLUMN upgrade_on_restore_enabled;
