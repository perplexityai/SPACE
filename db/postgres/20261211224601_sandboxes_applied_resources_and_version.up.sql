SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Node-applied compute resources and monotonic state version for public.sandboxes.
--
-- `vcpu`, `memory_mib`, and `disk_mib` hold caller-requested overrides (NULL when
-- inheriting template defaults). `applied_*` hold the effective resources reported
-- by the node or activation path, and stay permanently nullable with no default,
-- backfill, or index. `version` starts at 0 via PG11+ fast default (catalog-only,
-- no table rewrite) and is incremented by a separate trigger migration whenever
-- `lifecycle` or any `applied_*` column changes.
ALTER TABLE public.sandboxes
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN applied_vcpu integer,
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN applied_memory_mib integer,
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN applied_disk_mib integer,
    ADD COLUMN version bigint NOT NULL DEFAULT 0;

COMMENT ON COLUMN public.sandboxes.applied_vcpu IS
    'Effective vCPU count applied to the running sandbox runtime; NULL until reported by activation or node publication.';
COMMENT ON COLUMN public.sandboxes.applied_memory_mib IS
    'Effective memory in MiB applied to the running sandbox runtime; NULL until reported by activation or node publication.';
COMMENT ON COLUMN public.sandboxes.applied_disk_mib IS
    'Effective rootfs disk size in MiB applied to the sandbox runtime; NULL until reported.';
COMMENT ON COLUMN public.sandboxes.version IS
    'Monotonic per-sandbox counter incremented on every lifecycle or applied_* resource change; maintained by the sandboxes_version_bump trigger.';
