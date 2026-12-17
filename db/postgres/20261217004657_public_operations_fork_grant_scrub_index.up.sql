-- no-transaction
-- squawk-disable-assume-in-transaction
-- The fork_sandbox rows that still carry a federated service grant, for the
-- finished-payload scrub in public-operation retention. This index serves the
-- rule (fork_sandbox, {payload,federated_create,service_grant_base64}),
-- FORK_FEDERATED_SERVICE_GRANT_JSON_PATH in fork_operations.rs, registered in
-- both FEDERATED_OPERATION_PAYLOAD_SCRUB_RULES and
-- FORK_OPERATION_PAYLOAD_SCRUB_RULES.
--
-- 20261217004656 builds the create_sandbox index of the same shape and
-- explains the design: why the key is (kind, whether the payload carries the
-- path) and not partial, which plans match it, which updates stop being HOT,
-- and why the build is concurrent.
--
-- IF NOT EXISTS is omitted on purpose: a failed or cancelled concurrent build
-- can leave an INVALID index behind with no _sqlx_migrations row, and IF NOT
-- EXISTS would let a rerun skip the broken index and record the migration as
-- applied. To recover, quiesce any running space-db-migrator job, confirm
-- through pg_stat_activity, pg_stat_progress_create_index and pg_locks that no
-- session is still building or waiting for SHARE UPDATE EXCLUSIVE on
-- public.public_operations, then run this migration's down statement by hand
-- and rerun `space-db-migrator control-plane up`. Don't run
-- `space-db-migrator control-plane down` for an unrecorded failed build: it
-- rolls back the previous recorded migration.
--
-- Because `-- no-transaction` allows only one statement, this file can't set
-- its own lock_timeout or statement_timeout and inherits the session's bounds
-- (see db/README.md).
-- prefer-robust-stmts asks for the IF NOT EXISTS left out above.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_public_operations_fork_grant_scrub
    ON public.public_operations USING btree (
        kind,
        ((payload_json #> '{payload,federated_create,service_grant_base64}'::text[]) IS NOT NULL)
    );
