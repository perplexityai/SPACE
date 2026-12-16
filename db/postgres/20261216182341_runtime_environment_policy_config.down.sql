-- Roll back readers and writers of config before removing it.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse unless config is exactly '{}' or exactly
-- {"upgrade_on_restore_enabled": false}. Dropping any other value would discard
-- a setting, and rolling forward again would bring it back as its default
-- without anyone deciding to change it. That includes a value that isn't an
-- object, which no binary wrote on purpose and someone should look at first.
--
-- Check once before LOCK TABLE so a refusal doesn't block policy reads, then
-- take the lock the drop needs anyway and check again under READ COMMITTED's
-- fresh snapshot (set above even if default_transaction_isolation is stricter),
-- so a setting can't land between the check and the drop.
DO $$
BEGIN
    IF EXISTS (SELECT 1
                 FROM runtime_environment_policy
                WHERE config NOT IN ('{}'::jsonb,
                                     '{"upgrade_on_restore_enabled": false}'::jsonb)) THEN
        RAISE EXCEPTION 'runtime_environment_policy config holds a non-default '
            'setting, and dropping it would discard that setting; roll forward, or '
            'reset config to its defaults before rolling back this migration';
    END IF;
END;
$$;

LOCK TABLE runtime_environment_policy IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1
                 FROM runtime_environment_policy
                WHERE config NOT IN ('{}'::jsonb,
                                     '{"upgrade_on_restore_enabled": false}'::jsonb)) THEN
        RAISE EXCEPTION 'runtime_environment_policy config holds a non-default '
            'setting, and dropping it would discard that setting; roll forward, or '
            'reset config to its defaults before rolling back this migration';
    END IF;
END;
$$;

-- squawk-ignore ban-drop-column
ALTER TABLE runtime_environment_policy DROP COLUMN config;
