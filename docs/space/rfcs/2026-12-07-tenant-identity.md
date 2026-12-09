# Tenant identity

**Status: proposal.** SPACE has one identity for the owner of work: the tenant.
The calling service is identified separately, by its API key. This RFC fixes
the end state that callers and SPACE rely on, and the order in which the current
organization, federated-owner and user model moves onto it. It supersedes the
owner tuple in the
[federated owner ingress](../../../crates/l40_api/federated/identity/resolver/src/ingress.rs)
for new callers.

## Decisions requested

1. **Two identities.** `x-api-key` says which service calls. `x-tenant-id` says
   which tenant the request is for.
2. **The tenant ID is a column, not a table.** Every row that has an owner
   stores `tenant_id` as the caller sent it. SPACE keeps no tenants table, no
   registry and no mapping.
3. **Platform keys are trusted.** SPACE does not check that a tenant ID is
   legitimate. A platform key may name any tenant, including tenants with a
   customer-managed key.

## Terms

- **Tenant:** the customer that owns sandboxes, consumes quota and owns the
  encryption key. Identified by a `tenant_id` string chosen by the caller.
- **Service:** the trusted client that calls SPACE, identified by its API key.
- **Platform key:** an API key that serves many tenants and names one on each
  request.
- **Single-tenant key:** an API key whose tenant is fixed on the key.

## End state

### Tenant ID

- The tenant ID is the ID the calling platform already uses for the customer.
  Callers keep no mapping table.
- It is an opaque string of 1 to 128 characters. SPACE stores and compares it
  exactly as sent.
- The namespace is global, not per API key. Two services that send the same
  tenant ID act for the same tenant, so one quota and one key cover every
  service that serves it.
- The value never changes for a tenant. For a tenant with a customer-managed
  key it is the tenant reference SPACE sends the key broker, and every wrapped
  key is bound to it. A different value for the same customer is a different
  tenant, and its data is unreadable under the first one's keys.

### Requests

| Key type | `x-tenant-id` | Missing header |
| --- | --- | --- |
| Platform key | Required, taken as sent | 400, no fallback |
| Single-tenant key | Ignored if equal to the key's tenant, 400 if not | Uses the key's tenant |

- A tenant ID SPACE has never seen is valid. Its first request creates its
  first rows, with default settings.
- During migration, `x-space-federated-org-id` is accepted as an alias for
  `x-tenant-id`. A request that sends both with different values gets a 400.

### Trust

- SPACE trusts a platform key's tenant claim and does not verify it. Platform
  keys are held only by our own services; the trust is in the key, not in the
  header value.
- The accepted cost: a buggy or compromised service holding a platform key can
  act as any tenant. It can use that tenant's quota and capacity, and read,
  exec into or delete that tenant's sandboxes, not only the ones it created.
- Tenants with a customer-managed key get the same treatment. A per-tenant list
  of allowed keys would protect only the key path, while the same platform key
  can already exec into the tenant's running sandboxes and read decrypted data.
  The customer's control is at the key broker: revoking the key stops their
  sandboxes.
- The audit log and request logs record the API key on every call, so misuse
  can be traced to a service. Rows carry only `tenant_id`.

### Storage

- `tenant_id text NOT NULL` is the owner column on every owned row: sandboxes,
  snapshots, archives, templates, template releases, node groups, warm pools,
  public operations, idempotency records, API keys and the key tables.
- Rows that belong to no tenant, such as generic templates and the shared node
  groups, have `tenant_id` NULL. A check constraint on each table says which
  rows may be NULL.
- `tenant_id` is written once at insert and never updated. A trigger rejects
  any update that changes it.
- Child rows copy the tenant from their parent row, never from the request.
  Forks, restores, snapshots, archives and template releases inherit it. A
  request that names another tenant cannot move or adopt a row.
- Every read, exec, data-plane and delete path scopes by the row's
  `tenant_id`, not only create.

### Tenant settings

Most tenants have none. The few that do are described without a tenants table:

- **Dedicated capacity** is a node group row with that `tenant_id`.
- **Customer-managed key** and **custom quota** are entries in reviewed
  configuration keyed by tenant ID, in the same shape as the request-rate limit
  configuration. A tenant not listed gets defaults.

### Keyed by tenant

Quotas, request-rate limits, usage, dedicated node groups, template ownership
and customer-managed encryption all key on `tenant_id`.

### Customer-managed keys

- The key chain is unchanged: customer key, then a per-tenant intermediate key
  from the key broker, then one data encryption key (DEK) per sandbox, then the
  LUKS volume key.
- The broker's tenant reference is `tenant_id`.
- One DEK per sandbox for its whole life, wrapped under the tenant's current
  intermediate key. Rotation rewraps the DEK rows; LUKS headers and stored
  snapshots are untouched. A fork gets its own DEK.
- A DEK row lives as long as any archive or snapshot that needs it. Key tables
  never delete by cascade.
- SPACE authenticates to the key broker by workload identity. No per-user grant
  is needed, so suspend, restore and rotation work with no user present.
- Revocation reaches running sandboxes: a watchdog stops them within the
  documented window.

### What goes away

`organizations`, `users`, `sessions`, the federated owner and federated grant
tables, the issuer columns and every `org_id` and `*_user_id` owner column. The
actor on audit records is the API key.

## Migration

Existing rows keep the value the credential manager sends the key broker today:
`upstream_org_id` for federated organizations and the organization's `id` for
local ones. Existing wrapped keys stay valid and nothing is rewrapped.

### Phase 1: add and backfill

1. Add nullable `tenant_id` to every owned table.
2. Backfill in batches with `COALESCE(o.upstream_org_id, o.id::text)`, joined
   through `org_id`. Before the backfill, a read-only check confirms that no two
   organizations produce the same value; `upstream_org_id` is unique only per
   issuer today.
3. Every writer sets both `org_id` and `tenant_id`. A check reports any row
   where they disagree.
4. Accept `x-tenant-id` at ingress, with the alias and mismatch rules above.

### Phase 2: switch

1. Make `tenant_id` NOT NULL where the table requires it, and add the
   immutability trigger.
2. Reads, scoping, quotas and rate limits move from `org_id` to `tenant_id`.
3. The credential manager sends the broker `tenant_id`. A dry-run tool unwraps
   every existing DEK through the new value first; a clean run gates the switch.
4. Callers send `x-tenant-id`.

### Phase 3: remove

Drop the `org_id` and `*_user_id` columns, then `organizations`, `users`,
`sessions` and the federated tables. Until phase 2 is stable, the key path, the
key tables and `tenant_id` values do not change.

## Open questions

- Do template publication grants between tenants survive, or is a template
  only generic or owned by one tenant?
- Does a caller need to pass an end-user ID for audit, or is the API key enough?

## Not covered

- Per-service sub-limits inside a tenant's quota.
- Encryption of SPACE's own Postgres fields under the customer key.
- Proving a tenant claim.
