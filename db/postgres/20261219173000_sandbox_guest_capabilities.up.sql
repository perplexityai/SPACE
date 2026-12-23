SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- Observed guest capabilities reported by hosting nodes for each sandbox.
--
-- Stored as one nullable JSONB document (`ObservedGuestCapabilities`) holding
-- the sandbox's observed isolation class, guest OS, and advertised guest
-- setting keys (`supported_settings`). Control-plane admission uses this
-- observed document when present and falls back to the platform default when
-- NULL (older nodes or sandboxes not yet observed).
--
-- Nullable column with no default updates only the catalog without rewriting
-- existing rows, keeping mixed-version rollouts and rollbacks safe.

ALTER TABLE sandboxes
    ADD COLUMN guest_capabilities JSONB;

COMMENT ON COLUMN sandboxes.guest_capabilities IS
    'Node-reported observed guest capabilities JSONB ({isolation_class, guest_os, supported_settings}) used by guest_config admission';
