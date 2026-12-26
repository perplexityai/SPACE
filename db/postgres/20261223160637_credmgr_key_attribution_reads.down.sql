SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

DROP VIEW public.credmgr_restoring_fork_targets;
REVOKE SELECT (state) ON public.sandbox_k8s_executions FROM space_credmgr;
REVOKE SELECT (id, sandbox_id, org_id, source_node_id, artifact_origin, state, local_artifact_id)
    ON public.snapshots FROM space_credmgr;
