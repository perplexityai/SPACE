SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Durable per-cluster permission to upgrade a suspended sandbox to a newer
-- runtime environment when it restores. It's off until an operator enables it
-- through the policy store; nothing reads or writes it yet.
--
-- A constant default changes only the catalog, so the seeded policy row isn't
-- rewritten and reads as FALSE. Every policy read and write names its columns,
-- so binaries that predate this column keep working, and any later insert that
-- leaves it out records FALSE.
ALTER TABLE runtime_environment_policy
    ADD COLUMN upgrade_on_restore_enabled BOOLEAN NOT NULL DEFAULT FALSE;

COMMENT ON COLUMN runtime_environment_policy.upgrade_on_restore_enabled IS
    'Whether a suspended sandbox may upgrade to a newer runtime environment on restore; FALSE until enabled for this cluster';
