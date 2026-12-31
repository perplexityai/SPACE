SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandboxes WHERE network_policy_sources IS NOT NULL
               AND (network_policy_override_json IS NOT NULL OR cardinality(egress_profiles) > 0)) THEN
        RAISE EXCEPTION 'cannot discard materialized network policy source bindings';
    END IF;
END $$;

ALTER TABLE sandboxes DROP COLUMN network_policy_sources;
