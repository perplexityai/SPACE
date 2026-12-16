SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Per-cluster runtime environment settings, as one JSON object on the singleton
-- policy row, so a new setting doesn't need a new column. The first one is
-- upgrade_on_restore_enabled, whether a suspended sandbox may upgrade to a newer
-- runtime environment when it restores.
--
-- Code reads the object into a typed struct: a missing key takes that
-- setting's default, which is off for upgrade_on_restore_enabled. Writers set
-- one key at a time and leave the others as they are, so changing one setting
-- can't overwrite another. The CHECK keeps the value an object.
--
-- A constant default changes only the catalog, so the seeded policy row isn't
-- rewritten and reads as '{}'. Every policy read and write names its columns,
-- so binaries that predate this column keep working, and any later insert that
-- leaves it out records '{}'. The table holds one row, so the CHECK is validated
-- here rather than left NOT VALID.
ALTER TABLE runtime_environment_policy
    ADD COLUMN config JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- squawk-ignore constraint-missing-not-valid
    ADD CONSTRAINT runtime_environment_policy_config_is_object
        CHECK (jsonb_typeof(config) = 'object');

COMMENT ON COLUMN runtime_environment_policy.config IS
    'Per-cluster runtime environment settings as a JSON object; a missing key takes its default, and upgrade_on_restore_enabled defaults to false';
