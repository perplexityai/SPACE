-- Existing workspaces retain their original start/stop admission contract.
ALTER TABLE local_sandboxes ADD COLUMN activation_mode TEXT NOT NULL DEFAULT 'explicit_start'
    CHECK (activation_mode IN ('explicit_start', 'exec_on_demand'));
