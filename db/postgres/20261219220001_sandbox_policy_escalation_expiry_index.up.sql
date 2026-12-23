-- no-transaction
-- squawk-disable-assume-in-transaction
-- Non-partial B-tree index on `sandboxes.next_policy_escalation_expires_at`
-- so the policy escalation expiry sweeper can find due rows with a bounded
-- index range scan (`WHERE next_policy_escalation_expires_at <= $1 ORDER BY
-- next_policy_escalation_expires_at ASC LIMIT $2`).
--
-- Non-partial by design: the migration guard forbids partial indexes (see
-- db/README.md). B-tree deduplication stores NULL entries compactly as posting
-- lists while keeping non-null expiry timestamps sorted at the leading end of
-- the index.
--
-- CONCURRENTLY avoids blocking concurrent sandbox writes during the index
-- build; IF NOT EXISTS is omitted so an aborted build leaving an INVALID index
-- is not silently recorded as applied.
-- squawk-ignore require-lock-timeout, require-statement-timeout, prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_sandboxes_next_policy_escalation_expires_at
    ON public.sandboxes USING btree (next_policy_escalation_expires_at);
