-- Drops the informational counts with their constraint. Run after rolling the
-- application back: a release that writes them fails its report acceptance
-- without the columns.
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE firewall_rules_node_observations
    DROP COLUMN orphan_scan_started_at,
    DROP COLUMN orphan_count;
