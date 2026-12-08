-- Recreate the indexes as the baseline creates them.
CREATE INDEX idx_local_artifacts_last_touched ON local_artifacts (last_touched_at);

CREATE INDEX sandbox_cleanup_episodes_requested ON sandbox_cleanup_episodes(phase, requested_at);

CREATE INDEX idx_local_artifacts_backup_completed
    ON local_artifacts (backup_completed_at)
    WHERE backup_completed_at IS NOT NULL;

CREATE INDEX idx_sandbox_quarantine_history_quarantine
    ON sandbox_quarantine_history(quarantine_id, occurred_at DESC, id DESC);
