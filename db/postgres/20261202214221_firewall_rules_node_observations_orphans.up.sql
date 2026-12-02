SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The orphan count the node's latest accepted report carried, and when the
-- orphan scan behind it started. It counts entries of the kinds that can carry
-- traffic (untracked runtime processes, unknown sns- namespaces and nft rules
-- for missing links), not sandboxes: one orphaned sandbox can leave several.
-- Information only, kept beside the accepted report rather than in it: no
-- verdict reads it, and an older ClusterApi, which refuses unknown document
-- fields, never meets it. NULL is unknown; every existing row starts unknown.
--
-- The table has one row per node and ADD COLUMN takes ACCESS EXCLUSIVE anyway,
-- so the CHECK is validated here rather than left NOT VALID: every existing
-- row has NULLs and passes.
ALTER TABLE firewall_rules_node_observations
    ADD COLUMN orphan_count BIGINT,
    ADD COLUMN orphan_scan_started_at TIMESTAMPTZ,
    -- squawk-ignore constraint-missing-not-valid
    ADD CONSTRAINT firewall_rules_node_observations_orphans_check CHECK (
        (orphan_count IS NULL) = (orphan_scan_started_at IS NULL)
        AND (orphan_count IS NULL OR orphan_count >= 0)
        AND (orphan_scan_started_at IS NULL OR isfinite(orphan_scan_started_at))
    );

COMMENT ON COLUMN firewall_rules_node_observations.orphan_count IS
    'Orphan entries that can carry traffic (untracked runtime processes, unknown sns- namespaces, nft rules for missing links) the latest accepted report counted, not sandboxes; set with orphan_scan_started_at, NULL when unknown. Information only, never proof';
COMMENT ON COLUMN firewall_rules_node_observations.orphan_scan_started_at IS
    'When the node''s orphan scan behind orphan_count started, on the node''s clock';
