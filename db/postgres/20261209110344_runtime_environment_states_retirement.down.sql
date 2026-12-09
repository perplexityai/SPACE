-- Roll back environment-retirement readers and writers before removing the columns.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while any environment has retired_at IS NOT NULL: dropping the columns
-- would discard active retirements. Check before LOCK TABLE so a refusal doesn't
-- block traffic, then re-check under READ COMMITTED after locking users before
-- runtime_environment_states (matching DELETE FROM users' cascade lock order).
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM runtime_environment_states WHERE retired_at IS NOT NULL) THEN
        RAISE EXCEPTION 'runtime_environment_states has retired environments, '
            'and dropping retired_at would discard active retirements; '
            'roll forward, or clear retired_at before rolling back this migration';
    END IF;
END;
$$;

LOCK TABLE users, runtime_environment_states IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM runtime_environment_states WHERE retired_at IS NOT NULL) THEN
        RAISE EXCEPTION 'runtime_environment_states has retired environments, '
            'and dropping retired_at would discard active retirements; '
            'roll forward, or clear retired_at before rolling back this migration';
    END IF;
END;
$$;

-- Dropping the columns also drops their foreign key, CHECK constraints, and
-- column comments.
ALTER TABLE runtime_environment_states
    DROP COLUMN retired_at,
    DROP COLUMN retired_by_user_id,
    DROP COLUMN retired_reason;
