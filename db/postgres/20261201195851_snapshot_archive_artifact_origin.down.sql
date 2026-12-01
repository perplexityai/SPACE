SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

ALTER TABLE snapshots
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT snapshots_artifact_origin_check,
    -- squawk-ignore ban-drop-constraint
    DROP CONSTRAINT snapshots_artifact_identity_check,
    ADD CONSTRAINT snapshots_artifact_origin_check
        CHECK (artifact_origin IS NULL
               OR artifact_origin IN ('stop', 'suspend', 'snapshot', 'fork'))
        NOT VALID,
    ADD CONSTRAINT snapshots_artifact_identity_check
        CHECK ((local_artifact_id IS NULL AND artifact_kind IS NULL
                AND artifact_origin IS NULL AND artifact_snapshot_name IS NULL)
               OR (artifact_kind IS NOT NULL AND artifact_origin IS NOT NULL
                   AND (local_artifact_id IS NOT NULL OR artifact_origin = 'fork')))
        NOT VALID;

-- Refuse to strand archive rows under the narrower checks. The ALTER holds the
-- lock through this probe, so no archive row can slip in before commit.
SET LOCAL statement_timeout = '1s';
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM snapshots WHERE artifact_origin = 'archive') THEN
        RAISE EXCEPTION 'snapshots contain archive artifacts; cannot narrow artifact origin';
    END IF;
END;
$$;
