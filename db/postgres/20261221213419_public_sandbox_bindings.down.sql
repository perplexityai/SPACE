SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

-- Refuse while the table holds any row. Each row is a key a caller was told
-- names its sandbox, or was told takes no create: dropping the table loses
-- the first and forgets the second, so a create for a released key would be
-- admitted once the table returned. An image-only rollback runs no down and
-- keeps the table. To run this down, first delete the rows while no release
-- that serves the binding routes is deployed.
DO $$
DECLARE
    binding_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO binding_count FROM public_sandbox_bindings;
    IF binding_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop public_sandbox_bindings while % key row(s) exist; delete them first, while no release that serves the binding routes is deployed',
            binding_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

-- DROP TABLE removes the foreign key's internal triggers on organizations
-- under ACCESS EXCLUSIVE. Take that lock before the one on
-- public_sandbox_bindings, so that a concurrent deletion of an organization,
-- which locks its own table and then deletes its keys here, cannot deadlock
-- with this on lock order.
-- Check again under the locks, at READ COMMITTED, so that a key committed
-- while this waited for them is still refused.
LOCK TABLE organizations, public_sandbox_bindings IN ACCESS EXCLUSIVE MODE;

DO $$
DECLARE
    binding_count BIGINT;
BEGIN
    SELECT COUNT(*) INTO binding_count FROM public_sandbox_bindings;
    IF binding_count > 0 THEN
        RAISE EXCEPTION
            'cannot drop public_sandbox_bindings while % key row(s) exist; delete them first, while no release that serves the binding routes is deployed',
            binding_count
            USING ERRCODE = 'object_in_use';
    END IF;
END;
$$;

DROP TABLE public_sandbox_bindings;
