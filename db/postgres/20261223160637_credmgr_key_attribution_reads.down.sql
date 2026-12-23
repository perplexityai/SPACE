REVOKE SELECT (state) ON public.sandbox_k8s_executions FROM space_credmgr;
REVOKE SELECT (org_id, kind, target_id, state, payload_json)
    ON public.public_operations FROM space_credmgr;
REVOKE SELECT (id, sandbox_id, org_id, source_node_id, artifact_origin, state, local_artifact_id)
    ON public.snapshots FROM space_credmgr;
