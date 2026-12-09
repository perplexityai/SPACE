SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Durable per-environment retirement metadata on runtime_environment_states.
-- Retiring an environment marks that it is blocked with memory retired and
-- no longer counts as usable on any node. Existing rows and older binaries
-- leave all three columns NULL.
--
-- Take SHARE ROW EXCLUSIVE on users before ACCESS EXCLUSIVE on
-- runtime_environment_states to match DELETE FROM users' cascade order and
-- avoid a 40P01 deadlock (which space-db-migrator doesn't retry).
LOCK TABLE users IN SHARE ROW EXCLUSIVE MODE;

ALTER TABLE runtime_environment_states
    ADD COLUMN retired_at TIMESTAMPTZ,
    ADD COLUMN retired_by_user_id UUID,
    ADD COLUMN retired_reason TEXT,
    ADD CONSTRAINT runtime_environment_states_retired_by_user_id_fkey
        FOREIGN KEY (retired_by_user_id) REFERENCES users(id) ON DELETE SET NULL
        NOT VALID,
    ADD CONSTRAINT runtime_environment_states_retired_state_check
        CHECK (retired_at IS NULL OR (state = 'blocked' AND memory_retired))
        NOT VALID,
    ADD CONSTRAINT runtime_environment_states_retired_metadata_check
        CHECK (
            (
                retired_at IS NULL
                AND retired_by_user_id IS NULL
                AND retired_reason IS NULL
            )
            OR (
                retired_at IS NOT NULL
                AND retired_reason IS NOT NULL
                AND char_length(retired_reason) BETWEEN 1 AND 1024
            )
        )
        NOT VALID;

COMMENT ON COLUMN runtime_environment_states.retired_at IS
    'When an operator retired the environment; NULL until retired. Requires state = blocked and memory_retired = TRUE';
COMMENT ON COLUMN runtime_environment_states.retired_by_user_id IS
    'Actor recorded when retiring the environment; NULL before retirement, when unattributed, or after user deletion';
COMMENT ON COLUMN runtime_environment_states.retired_reason IS
    'Reason (1..=1024 characters) recorded when retiring the environment; NULL before retirement';
