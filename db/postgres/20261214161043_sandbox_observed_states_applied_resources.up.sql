SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Node-observed applied compute resources on public.sandbox_observed_states.
--
-- `public.sandboxes` holds the desired activation shape (`vcpu`, `memory_mib`,
-- `disk_mib`, NULL when inheriting defaults). Effective runtime resources
-- reported by nodes (launch shape and post-resize cgroup values) belong on
-- `public.sandbox_observed_states` alongside the rest of the node's published
-- per-sandbox view. All three columns stay permanently nullable with no default,
-- backfill, or index.
ALTER TABLE public.sandbox_observed_states
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN applied_vcpu integer,
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN applied_memory_mib integer,
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN applied_disk_mib integer;

COMMENT ON COLUMN public.sandbox_observed_states.applied_vcpu IS
    'Effective vCPU count reported by the node for the running sandbox runtime; NULL until reported via node publication.';
COMMENT ON COLUMN public.sandbox_observed_states.applied_memory_mib IS
    'Effective memory in MiB reported by the node for the running sandbox runtime; NULL until reported via node publication.';
COMMENT ON COLUMN public.sandbox_observed_states.applied_disk_mib IS
    'Effective rootfs disk size in MiB reported by the node for the sandbox runtime; NULL until reported via node publication.';
