SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Latest external caller-requested stop and activation timestamps on a sandbox,
-- owned by the sandbox row so their lifetime matches the sandbox rather than
-- expiring with finished `public_operations` rows.
--
-- `sandboxes.lifecycle_changed_at` changes on internal controller, node-drain,
-- orphan-reconciler, and runtime-upgrade campaign transitions as well as on
-- public or admin calls, and no-op external calls (`already_completed`) never
-- change `sandboxes.lifecycle` at all. Recording caller intent at the external
-- API/admin operation handler boundary (including repeated caller stops on a
-- sandbox a campaign just stopped, and excluding shared internal controller
-- paths so campaigns never fence themselves) lets runtime-upgrade fences answer
-- whether a caller stopped or activated the sandbox since a baseline instant
-- without retaining expired `public_operations` rows or coupling to operation
-- JSON payloads.
--
-- Both columns stay permanently nullable with no default, backfill, or index:
-- NULL means no external stop (or external activation) has been recorded on
-- this sandbox — the normal state of every newly created sandbox that has never
-- been stopped, as well as rows predating the writers — and fences read them on
-- a row already fetched by primary key `sandboxes_pkey`. During mixed-version
-- rollout before all writers populate them, NULL falls back to unexpired
-- `public_operations` rows. Adding nullable columns without a default changes
-- the catalog only; no heap row is rewritten and no index is touched.
ALTER TABLE public.sandboxes
    ADD COLUMN last_external_stopped_at TIMESTAMPTZ,
    ADD COLUMN last_external_activated_at TIMESTAMPTZ;

COMMENT ON COLUMN public.sandboxes.last_external_stopped_at IS
    'Timestamp of the latest external public or admin stop, kill, or non-auto-restarting rollback recorded on this sandbox (including repeated stop requests on an already-stopped sandbox); NULL when never externally stopped.';
COMMENT ON COLUMN public.sandboxes.last_external_activated_at IS
    'Timestamp of the latest external public or admin start, wake, restore, or auto-restarting rollback recorded on this sandbox; NULL when never externally activated after creation.';
