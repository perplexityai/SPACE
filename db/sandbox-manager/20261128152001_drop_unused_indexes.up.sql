-- Drop four non-unique indexes.
-- No production statement's plan uses them, so dropping them changes no statement's result.
DROP INDEX idx_local_artifacts_last_touched;
-- space-allow-rollback-unsafe: idx_local_artifacts_last_touched: schema: non-unique and named by no statement; no production statement's plan used it on the initial public release, on #714 or when it was dropped
DROP INDEX sandbox_cleanup_episodes_requested;
-- space-allow-rollback-unsafe: sandbox_cleanup_episodes_requested: schema: non-unique and named by no statement; no production statement's plan used it on the initial public release, on #714 or when it was dropped
DROP INDEX idx_local_artifacts_backup_completed;
-- space-allow-rollback-unsafe: idx_local_artifacts_backup_completed: schema: non-unique and named by no statement; no production statement's plan used it on the initial public release, on #714 or when it was dropped
DROP INDEX idx_sandbox_quarantine_history_quarantine;
-- space-allow-rollback-unsafe: idx_sandbox_quarantine_history_quarantine: schema: non-unique and named by no statement; no production statement's plan used it on the initial public release, on #714 or when it was dropped
