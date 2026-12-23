-- Key ownership reads use execution state, recorded fork work, and snapshot sources.
GRANT SELECT (state) ON public.sandbox_k8s_executions TO space_credmgr;
GRANT SELECT (org_id, kind, target_id, state, payload_json)
    ON public.public_operations TO space_credmgr;
GRANT SELECT (id, sandbox_id, org_id, source_node_id, artifact_origin, state, local_artifact_id)
    ON public.snapshots TO space_credmgr;
