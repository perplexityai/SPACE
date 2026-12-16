-- Roll back readers and writers of config before removing it.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while config holds a setting other than a default: dropping it would
-- discard that setting, and rolling forward again would bring it back as its
-- default without anyone deciding to change it. A config that's '{}', or that
-- only records upgrade_on_restore_enabled as false, carries nothing and may be
-- rolled back.
--
-- Check once before LOCK TABLE so a refusal doesn't block policy reads, then
-- take the lock the drop needs anyway and check again under READ COMMITTED's
-- fresh snapshot (set above even if default_transaction_isolation is stricter),
-- so a setting can't land between the check and the drop.
DO $$
BEGIN
    IF EXISTS (SELECT 1
                 FROM runtime_environment_policy
                WHERE config - 'upgrade_on_restore_enabled' <> '{}'::jsonb
                   OR config -> 'upgrade_on_restore_enabled' <> 'false'::jsonb) THEN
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
                WHERE config - 'upgrade_on_restore_enabled' <> '{}'::jsonb
                   OR config -> 'upgrade_on_restore_enabled' <> 'false'::jsonb) THEN
        RAISE EXCEPTION 'runtime_environment_policy config holds a non-default '
            'setting, and dropping it would discard that setting; roll forward, or '
            'reset config to its defaults before rolling back this migration';
    END IF;
END;
$$;

ALTER TABLE runtime_environment_policy
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT runtime_environment_policy_config_is_object,
    -- squawk-ignore ban-drop-column
    DROP COLUMN config;
