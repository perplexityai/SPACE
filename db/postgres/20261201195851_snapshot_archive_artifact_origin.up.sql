SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Widen the baseline's NOT VALID checks in one transaction without scanning snapshots.
ALTER TABLE snapshots
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT snapshots_artifact_origin_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT snapshots_artifact_identity_check,
    ADD CONSTRAINT snapshots_artifact_origin_check
        CHECK (artifact_origin IS NULL
               OR artifact_origin IN ('stop', 'suspend', 'snapshot', 'fork', 'archive'))
        NOT VALID,
    ADD CONSTRAINT snapshots_artifact_identity_check
        CHECK ((local_artifact_id IS NULL AND artifact_kind IS NULL
                AND artifact_origin IS NULL AND artifact_snapshot_name IS NULL)
               OR (artifact_kind IS NOT NULL AND artifact_origin IS NOT NULL
                   AND ((artifact_origin <> 'archive'
                         AND (local_artifact_id IS NOT NULL OR artifact_origin = 'fork'))
                        OR (artifact_origin = 'archive' AND type = 'disk'
                            AND artifact_kind = 'disk' AND local_artifact_id IS NULL))))
        NOT VALID;
