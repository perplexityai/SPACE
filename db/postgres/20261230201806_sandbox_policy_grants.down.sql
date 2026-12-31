SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

LOCK TABLE sandbox_policy_grants IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM sandbox_policy_grants) THEN
        RAISE EXCEPTION 'cannot discard retained grant evidence';
    END IF;
END $$;
DROP TABLE sandbox_policy_grants;
