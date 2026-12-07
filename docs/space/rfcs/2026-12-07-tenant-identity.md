# Tenant identity

**Status: accepted.** SPACE has one identity concept for the owner of work: the
tenant. The calling service is identified separately, by its API key. This RFC
fixes the contract that callers and SPACE rely on, and the order in which the
current organization, federated-owner and user model moves onto it. It
supersedes the owner tuple in the
[federated owner ingress](../../../crates/l40_api/federated/identity/resolver/src/ingress.rs)
for new callers.

## Decisions requested

1. **Two identities.** `x-api-key` says which service calls. `x-tenant-id` says
   which tenant the request is for. Quotas, rate limits, usage, dedicated node
   groups, template ownership and customer-managed encryption key on the tenant.
2. **The tenant ID is the caller's own ID, global and immutable.** SPACE keeps no
   mapping and never rewrites the value.
3. **Most tenants are never registered.** Only tenants with settings are set up
   ahead of their first request.

## Terms

- **Tenant:** the customer that owns sandboxes, consumes quota and owns the
  encryption key. Identified by a `tenant_id` string chosen by the caller.
- **Service:** the trusted client that calls SPACE, identified by its API key.
- **Platform key:** an API key that serves many tenants and must name one on
  each request.
- **Single-tenant key:** an API key whose tenant is fixed on the key.
- **Bespoke tenant:** a tenant with settings, such as dedicated nodes, a
  customer-managed key or a custom quota.

## The contract

### Tenant ID

- The tenant ID is the ID the calling platform already uses for the customer.
  Callers keep no mapping table.
- The namespace is global, not per API key. Two services that send the same
  tenant ID act for the same tenant, so one quota and one key cover every
  service that serves it.
- The value never changes for a tenant. For a tenant with a customer-managed
  key, it is the tenant reference that SPACE sends the key broker, and every
  wrapped key is bound to it. A different value for the same customer is a
  different tenant, and its data is unreadable under the first one's keys.
  SPACE fails closed on a mismatch.

### Requests

| Key type | `x-tenant-id` | Missing header | Unknown tenant |
| --- | --- | --- | --- |
| Platform key | Required | 400, no fallback | Created with default settings |
| Single-tenant key | Ignored if equal to the key's tenant, 400 if not | Uses the key's tenant | Not possible |

- SPACE trusts a platform key's claim for tenants with default settings. A
  wrong ID can consume another tenant's quota or capacity. That is the accepted
  cost of not registering every tenant.
- During migration, `x-space-federated-org-id` is accepted as an alias for
  `x-tenant-id`. A request that sends both with different values gets a 400.

### Sandboxes

- A sandbox's tenant is read from its row, never from a later request. A
  restore, fork or delete that names another tenant cannot move it.
- A fork or restore inherits the parent's tenant.
- Every read, exec and data-plane path scopes by the sandbox's tenant, not only
  create.

### Bespoke tenants

- An operator sets a bespoke tenant up through one admin-only, idempotent call,
  `RegisterTenant(tenant_id, settings)`, or a reviewed configuration entry. The
  same call updates settings.
- A registered tenant is `provisioning` until its settings are ready, then
  `active`. A request for a tenant whose lookup fails, or that is still
  `provisioning`, gets a 503, never default settings.
- Deleting a tenant is admin-only and soft first. Rows that hold wrapped keys
  are never removed by a cascade.

### Customer-managed keys

- The key chain is unchanged: customer key, then a per-tenant intermediate key
  from the key broker, then one data encryption key (DEK) per sandbox, then the
  LUKS volume key.
- One DEK per sandbox for its whole life, wrapped under the tenant's current
  intermediate key. Rotation rewraps the DEK rows; LUKS headers and stored
  snapshots are untouched. A fork gets its own DEK.
- A DEK row lives as long as any archive or snapshot that needs it.
- SPACE authenticates to the key broker by workload identity, and exchanges it
  for a short-lived, single-tenant token for enrolled tenants. No per-user
  grant is needed, so suspend, restore and rotation work with no user present.
- Revocation reaches running sandboxes: a watchdog stops them within the
  documented window.

## Migration

The migration keeps every existing organization row and its ID, so foreign keys
and the bindings of existing wrapped keys stay valid. Nothing is rewrapped.

### Phase 1: minimum tenant identity

1. Add `organizations.tenant_id`, a stored generated column equal to
   `upstream_org_id` for federated organizations and to `id` for local ones.
   This is the value the credential manager already sends the key broker, so
   the binding is equal by construction, with no backfill job and no writer
   change.
2. After a read-only check finds no duplicates, add a unique index on it.
3. Accept `x-tenant-id` at ingress, with the alias and mismatch rule above.
4. The credential manager reads the broker tenant from `tenant_id`, and reports
   any difference from the previous lookup.
5. A dry-run tool unwraps every existing DEK through the new lookup. A clean
   run gates any later change to the key path.
6. Callers send `x-tenant-id`.

In this phase `sandboxes.org_id` is an immutable reference to a row whose
`tenant_id` is immutable, so the sandbox's tenant is already pinned without a
second copy that could drift.

### Phase 2: customer-managed keys on the tenant

The encryption flag lives on the tenant row and is set only through
`RegisterTenant`. Key tables move from cascade to restrict deletes, the
revocation watchdog lands, and authentication moves to workload identity.

### Phase 3: cleanup, in parallel with phase 2

- Remove the federated organization and user upserts and the issuer columns.
- Rename `organizations` to `tenants` and drop the console branding columns.
- Make the `*_user_id` columns nullable, record the API key as the actor, and
  drop `users` and `sessions` last.
- Add `sandboxes.tenant_id` when `org_id` goes away.
- Until phase 2 is stable, the key path, the key tables and `tenant_id` values
  do not change.

## Not covered

- Per-service sub-limits inside a tenant's quota.
- Encryption of SPACE's own Postgres fields under the customer key.
- Proving the tenant claim for tenants with default settings.
