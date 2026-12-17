ALTER TABLE sandboxes ADD COLUMN guest_config_json TEXT;
ALTER TABLE sandboxes ADD COLUMN guest_config_generation INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sandboxes ADD COLUMN guest_config_applied_generation INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sandboxes ADD COLUMN guest_config_apply_state TEXT;
ALTER TABLE sandboxes ADD COLUMN guest_config_apply_error TEXT;
ALTER TABLE sandboxes ADD COLUMN guest_config_service_generation TEXT;
