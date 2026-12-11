SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '5s';

-- The lease token under which a controller started handling a firewall rules
-- rollout item, written just before it starts. A redrive of a lapsed lease
-- charges an issued item's attempt only when this equals the lapsed lease's
-- token, so a lease that was claimed but never reached (its tick stopped
-- first) is taken back uncharged, while a target whose handling keeps
-- crashing the controller still fails at its attempt limit.
--
-- Nullable with no default: adding it changes only the catalog. A stamp left
-- from an earlier lease no longer equals the item's token once it's leased
-- again, so nothing clears it. Rows written by an older controller have no
-- stamp, so their lapses are refunded rather than charged by a newer redrive.
ALTER TABLE public.firewall_rules_rollout_items
    ADD COLUMN handling_token UUID;

COMMENT ON COLUMN public.firewall_rules_rollout_items.handling_token IS
    'Lease token under which handling of the item started; a lapsed lease is charged only when it equals lease_token.';
