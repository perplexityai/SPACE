-- Roll back readers and writers of guest_config columns before running this migration.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- squawk-ignore ban-drop-column
ALTER TABLE sandboxes
    DROP COLUMN guest_config_service_generation,
    DROP COLUMN guest_config_apply_error,
    DROP COLUMN guest_config_apply_state,
    DROP COLUMN guest_config_applied_generation,
    DROP COLUMN guest_config_generation,
    DROP COLUMN guest_config_override;

-- squawk-ignore ban-drop-column
ALTER TABLE templates
    DROP COLUMN guest_config;
