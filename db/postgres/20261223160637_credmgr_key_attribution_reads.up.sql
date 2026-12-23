SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

-- Keep operation payloads private while exposing the recorded restoring pair.
CREATE VIEW public.credmgr_restoring_fork_targets WITH (security_barrier = true) AS
WITH forks AS (
    SELECT org_id, target_id,
        CASE WHEN pg_input_is_valid(payload_json #>> '{payload,source_sandbox_id}', 'pg_catalog.uuid')
             THEN (payload_json #>> '{payload,source_sandbox_id}')::UUID
        END AS source_sandbox_id,
        CASE WHEN pg_input_is_valid(payload_json #>> '{payload,target_sandbox_id}', 'pg_catalog.uuid')
             THEN (payload_json #>> '{payload,target_sandbox_id}')::UUID
        END AS target_sandbox_id
    FROM public.public_operations
    WHERE kind = 'fork_sandbox'
      AND state IN ('queued', 'running')
      AND payload_json ->> 'version' = '1'
      AND payload_json #>> '{payload,workflow,phase}' = 'restoring_target'
)
SELECT org_id, source_sandbox_id, target_sandbox_id
FROM forks
WHERE source_sandbox_id IS NOT NULL AND target_sandbox_id IS NOT NULL
  AND target_id IN (source_sandbox_id::TEXT, 'sbx_' || source_sandbox_id::TEXT);

GRANT SELECT ON public.credmgr_restoring_fork_targets TO space_credmgr;
GRANT SELECT (state) ON public.sandbox_k8s_executions TO space_credmgr;
GRANT SELECT (id, sandbox_id, org_id, source_node_id, artifact_origin, state, local_artifact_id)
    ON public.snapshots TO space_credmgr;
