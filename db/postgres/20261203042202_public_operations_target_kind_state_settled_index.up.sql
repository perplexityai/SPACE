-- no-transaction
-- squawk-disable-assume-in-transaction
-- Composite settled-order B-tree on public_operations for per-target active
-- queue probes and bounded rollout-fallback receipt checks.
--
-- Active per-sandbox queue probes (earliest_active_on_sandbox,
-- sandbox_creates_in_flight, superseding_delete, joinable_on_sandbox, and
-- external-operation in-flight fence checks) and bounded rollout-fallback
-- receipt probes filter a target's operations by (org_id, target_type,
-- target_id, kind, state) and order or bound them by
-- (COALESCE(completed_at, requested_at), operation_id) — which equals
-- (requested_at, operation_id) on queued and running rows where completed_at is
-- NULL. The baseline partial index idx_public_operations_target covers only
-- (org_id, target_type, target_id), so a sandbox with thousands of finished
-- non-lifecycle operations within the normal gc_after window (such as
-- checkpoint_sandbox or update_sandbox) forces a linear heap filter per probe,
-- and under force_generic_plan with an array parameter on kind the planner can
-- abandon idx_public_operations_target for a sequential scan.
--
-- Ordering kind ahead of state serves both single-kind active or succeeded
-- probes (where kind = $k AND state = ... pins the leading columns for a direct
-- forward or backward range seek with no Sort) and callers where kind is
-- constrained at top level while state spans queued and running (or an
-- active-or-settled-since rollout fallback), skipping non-lifecycle history on
-- the target. Multi-kind ScalarArrayOp scans with ORDER BY ... LIMIT 1 read
-- only the listed kind slices and do a bounded top-N Sort unless decomposed per
-- kind; OR predicates across state under force_generic_plan require UNION ALL
-- by state (or literal kind IN (...)) to keep this index.
-- idx_public_operations_target stays for callers that filter on
-- (org_id, target_type, target_id) without kind.
--
-- Not partial on target_type IS NOT NULL AND target_id IS NOT NULL or active
-- states: the migration guard forbids partial indexes in forward and rollback
-- migrations (see db/README.md). Targetless operations (where target_type and
-- target_id are NULL) and terminal rows therefore carry entries here until GC
-- sweeps them; operation_id makes every key unique, so B-tree deduplication
-- can't merge null-target or repeated-kind entries and each row occupies a
-- distinct index tuple.
--
-- public_operations has no UPDATE trigger. org_id, target_type, target_id,
-- kind, requested_at, and operation_id never change after INSERT; state is
-- already indexed by idx_public_operations_org_state,
-- idx_public_operations_state_next_attempt, idx_public_operations_claim, and
-- idx_public_operations_gc; and completed_at is only written in the terminal
-- transition updates (cancel_superseded_create, expire_each, complete_claimed,
-- fail_claimed, expire_claimed) that already change state. Claim renewals
-- (claimed_at, updated_at), payload updates (payload_json, updated_at), and
-- actor handovers (actor_user_id, updated_at) touch none of these columns and
-- stay HOT.
--
-- CONCURRENTLY because public_operations takes writes on every public API
-- mutation and operation state transition: a plain CREATE INDEX holds SHARE and
-- stalls writers for the build's duration, whereas CONCURRENTLY takes SHARE
-- UPDATE EXCLUSIVE so DML continues. That makes this a single-statement
-- `-- no-transaction` migration, which space-db-migrator doesn't retry.
--
-- IF NOT EXISTS is omitted on purpose: a failed or cancelled concurrent build
-- can leave an INVALID index behind with no _sqlx_migrations row, and IF NOT
-- EXISTS would let a rerun skip the broken index and record the migration as
-- applied. (If the migrator process is terminated after PostgreSQL finishes
-- validating the index on the server but before SQLx inserts the
-- _sqlx_migrations row, the valid index also lacks a history row and the next
-- run likewise fails with 42P07.) To recover, first quiesce any running or
-- retrying space-db-migrator jobs and confirm via pg_stat_activity,
-- pg_stat_progress_create_index, and pg_locks that no session is building,
-- waiting for SHARE UPDATE EXCLUSIVE on public.public_operations, or recording
-- _sqlx_migrations, then run `DROP INDEX CONCURRENTLY IF EXISTS
-- public.idx_public_operations_target_kind_state_settled;` manually and rerun
-- `space-db-migrator control-plane up`. Don't run `space-db-migrator
-- control-plane down` to clean up an unrecorded failed build, because `down`
-- rolls back the previous recorded migration in _sqlx_migrations.
--
-- Because `-- no-transaction` allows only one statement, this file can't set
-- its own lock_timeout or statement_timeout and inherits the session's bounds:
-- space_migrator's 5min lock_timeout and 10min statement_timeout on incremental
-- deploys (unbounded if bootstrap-roles hasn't provisioned space_migrator yet,
-- or the 1s/5s session settings leaked by earlier migrations during empty-table
-- catalog replays; see db/README.md). Phase 2 of CREATE INDEX CONCURRENTLY
-- waits for every transaction in the database holding a snapshot older than the
-- second table scan, regardless of which tables that transaction reads, so a
-- long-lived transaction can push the build past the session timeout and leave
-- an INVALID index.
-- prefer-robust-stmts asks for the IF NOT EXISTS left out above.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_public_operations_target_kind_state_settled
    ON public.public_operations USING btree (
        org_id,
        target_type,
        target_id,
        kind,
        state,
        COALESCE(completed_at, requested_at),
        operation_id
    );
