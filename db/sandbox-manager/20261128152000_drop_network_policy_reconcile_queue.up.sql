-- Drop the network-policy reconcile queue. #714 removed its last writes, and
-- nothing has read it since, so a release from #714 on runs without it.
DROP TABLE network_policy_reconcile_queue;
-- space-allow-rollback-unsafe: network_policy_reconcile_queue: schema: #714 removed its last writes and nothing reads it, so a release from #714 on runs without the table
