SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Why a firewall rollout went past a target without proving it, and when.
-- The controller marks a pending target `node_offline` during the rollout once
-- its node has gone without a fresh status for longer than its offline cutoff;
-- leasing then passes it by, and completion counts it as skipped. Completion
-- marks the pending targets it skips because their node is gone
-- (`node_unregistered`) or being terminated (`node_fenced`). The mark stays
-- after the rollout finishes, so a completed rollout with skips can be told
-- apart from a clean one.
--
-- A mark only counts while its item is pending: an image that predates these
-- columns ignores them and may still lease and finish a marked item, and every
-- reader then treats the item by its phase.
--
-- Nullable columns with no default change the catalog only; no row is
-- rewritten. The CHECKs are NOT VALID so adding them doesn't scan the table;
-- every existing row is NULL in all three and satisfies them, and new writes
-- are checked either way.
ALTER TABLE firewall_rules_rollout_items
    ADD COLUMN skip_reason TEXT,
    ADD COLUMN skipped_at TIMESTAMPTZ,
    ADD COLUMN offline_since TIMESTAMPTZ,
    ADD CONSTRAINT firewall_rules_rollout_items_skip_reason_check CHECK (
        skip_reason IN ('node_offline', 'node_unregistered', 'node_fenced')
    ) NOT VALID,
    ADD CONSTRAINT firewall_rules_rollout_items_skip_pair_check CHECK (
        (skip_reason IS NULL) = (skipped_at IS NULL)
            AND (skipped_at IS NULL OR isfinite(skipped_at))
    ) NOT VALID,
    ADD CONSTRAINT firewall_rules_rollout_items_offline_since_check CHECK (
        (offline_since IS NOT NULL)
            = (skip_reason IS NOT DISTINCT FROM 'node_offline')
            AND (offline_since IS NULL OR isfinite(offline_since))
    ) NOT VALID;

COMMENT ON COLUMN firewall_rules_rollout_items.skip_reason IS
    'Why the rollout skipped this target: node_offline, node_unregistered or node_fenced; NULL when not skipped. Counts only while the item is pending';
COMMENT ON COLUMN firewall_rules_rollout_items.skipped_at IS
    'When the target was skipped; set exactly when skip_reason is';
COMMENT ON COLUMN firewall_rules_rollout_items.offline_since IS
    'For a node_offline skip, when the node''s last status went stale (or it registered, if it never published one)';
