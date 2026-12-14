# Tenant identity

**Status: proposal.** SPACE has one identity for the owner of work: the tenant.
The caller names it on every request with `x-tenant-id`, and SPACE trusts the
caller completely. This RFC fixes the end state that callers and SPACE rely
on, and the order in which the current organization, federated-owner and user
model moves onto it. It supersedes the owner tuple in the
[federated owner ingress](../../../crates/l40_api/federated/identity/resolver/src/ingress.rs)
for new callers.

## Decisions requested

1. **The caller is fully trusted.** Authenticating end users, deciding which
   tenant a request belongs to, and authorizing what that tenant may do are
   the caller's job. SPACE authenticates the API key and takes the tenant as
   sent. It runs no tenant checks of its own.
2. **One header.** `x-tenant-id` says which tenant a request is for. The
   federated org and user headers are removed, not aliased.
3. **The tenant ID is a UUID column, not a table.** Every owned row stores
   `tenant_id uuid`. SPACE keeps no tenants table, no registry and no mapping.
4. **A missing tenant is the nil tenant.** A request without `x-tenant-id`
   runs as `00000000-0000-0000-0000-000000000000`.

## Terms

- **Tenant:** the customer that owns sandboxes, consumes quota and owns the
  encryption key. Identified by a UUID chosen by the caller.
- **Caller:** the service that calls SPACE, identified by its API key.
- **Nil tenant:** `00000000-0000-0000-0000-000000000000`, the tenant of every
  request that names none.

## End state

### Tenant ID

- The tenant ID is the UUID the caller already uses for the customer. For
  Computer that is the Perplexity organization UUID it sends today as
  `x-space-federated-org-id`. Callers keep no mapping table.
- It is a UUID. SPACE stores it as `uuid` and always writes it in canonical
  form (lowercase, hyphenated), on rows and on the wire to the key broker.
- The namespace is global, not per API key. Two callers that send the same
  tenant ID act for the same tenant, so one quota and one key cover every
  caller that serves it.
- The value never changes for a tenant. For a tenant with a customer-managed
  key it is the tenant reference SPACE sends the key broker, and every wrapped
  key is bound to it. A different value for the same customer is a different
  tenant, and its data is unreadable under the first one's keys.

### Requests

| `x-tenant-id` | Result |
| --- | --- |
| A UUID | The request runs as that tenant |
| Missing | The request runs as the nil tenant |
| Not a UUID | 400 |

- Any authenticated API key may send `x-tenant-id`. SPACE does not check which
  tenants a key may name, whether a tenant exists, or whether the request's
  end user belongs to it.
- A tenant ID SPACE has never seen is valid. Its first request creates its
  first rows, with default settings.
- Parsing the header as a UUID is input validation, not authorization: a value
  SPACE cannot store is refused, and nothing else is.

### Trust

- SPACE trusts the caller's tenant claim and does not verify it. The trust is
  in the caller, not in the header value.
- The caller owns end-user authentication, the mapping from request to
  tenant, and every decision about what a tenant may do. SPACE adds no
  per-key tenant allowlist, no tenant ownership check and no per-user scope.
- The accepted cost: a buggy or compromised caller can act as any tenant. It
  can use that tenant's quota and capacity, and read, exec into or delete that
  tenant's sandboxes, not only the ones it created. Tenants with a
  customer-managed key get the same treatment; their control is at the key
  broker, where revoking the key stops their sandboxes.
- The audit log and request logs record the API key on every call, so misuse
  can be traced to a caller. Rows carry only `tenant_id`.

### Nil tenant

- Every request without `x-tenant-id` shares the nil tenant, including
  Computer users with no organization.
- It is a tag, not an isolation boundary: quotas, rate limits and
  customer-managed keys must not depend on it.
- SPACE counts requests that fall back to it, so callers that still need to
  send the header can be found.

### Storage

- `tenant_id uuid` is the owner column on every owned row: sandboxes,
  snapshots, archives, templates, template releases, node groups, warm pools,
  public operations, idempotency records, API keys and the key tables.
- Rows that belong to no tenant, such as generic templates and the shared node
  groups, have `tenant_id` NULL. A check constraint on each table says which
  rows may be NULL.
- `tenant_id` is written at insert. A trigger refuses any later change, except
  moving a row off the nil tenant once, so rows created before their caller
  sent the header can be settled.
- Child rows copy the tenant from their parent row, never from the request.
  Forks, restores, snapshots, archives and template releases inherit it.
- Reads, exec, data-plane and delete paths scope by the request's tenant
  against the row's `tenant_id`. That scoping is what keeps one tenant's
  traffic on its own rows; it is not a check on the caller.

### Tenant settings

Most tenants have none. The few that do are described without a tenants table:

- **Dedicated capacity** is a node group row with that `tenant_id`.
- **Customer-managed key** and **custom quota** are entries in reviewed
  configuration keyed by tenant ID, in the same shape as the request-rate limit
  configuration. A tenant not listed gets defaults.

### Workloads keyed by tenant

Each of these keys on `tenant_id` in the end state. The table gives what it
keys on today and whether keying it on a trusted, caller-supplied tenant works.

| Workload | Today | On `tenant_id` | Works? |
| --- | --- | --- | --- |
| Billing and usage | SPACE does no metering. Callers bill on their own IDs. API platform bills on `api_org_id`, a random UUID. | Usage SPACE reports carries `tenant_id`. The caller maps it to its billing account. | Yes. Both known callers already hold a UUID per billed customer. SPACE never needs to know about billing accounts. |
| Request-rate limits | One cluster-wide bucket per endpoint, checked before auth (#2987, closed). Nothing per customer. | A per-tenant bucket, keyed by `x-tenant-id`. | Yes, if the check moves after key auth: the header is trusted only on an authenticated request. The nil tenant is one shared bucket, so untagged traffic needs its own limit or an exemption. |
| Sandbox quotas | Live sandboxes counted per `org_id`, plus a per-user share keyed by user (`public_operations::quota`). | Count by `sandboxes.tenant_id`. Custom limits come from configuration keyed by tenant. | Yes, after Phase 2 adds an index on live rows by `tenant_id`. The nil tenant must not share one quota, so org-keyed counting stays until callers send the header. The per-user share has no tenant equivalent; a caller that wants it enforces it itself. |
| Dedicated node groups | `node_groups` row with a dedicated `org_id`. Placement admits a template only onto its org's group. | A `tenant_id` on the node group row. Placement matches it against the sandbox's `tenant_id`. | Yes. Under full trust, any key that sends a tenant gets that tenant's dedicated capacity. That matches the trust model, and it is the caller's responsibility. |
| BYOK and credential encryption | Keys stored by `org_id`. The broker name is `COALESCE(upstream_org_id, organizations.id)`, plus a per-user sealed grant. Wrapped DEKs bind `organizations.id` in their AAD. | Key tables keyed by `tenant_id`. The broker name is `tenant_id`. SPACE authenticates as a workload, with no grant. | Partly. The broker name carries over unchanged. Two things are still needed: the broker must accept workload identity, and existing AAD must be handled before the drop (see Customer-managed keys). |
| Template ownership | `templates.org_id` | `templates.tenant_id` | Yes. Same shape as sandboxes. |

### Customer-managed keys

- The key chain is unchanged: customer key, then a per-tenant intermediate key
  from the key broker, then one data encryption key (DEK) per sandbox, then the
  LUKS volume key.
- The broker backs two things today: sandbox volume encryption for BYOK
  tenants, and the credential manager's `Encrypt`/`Decrypt` for any tenant on
  a deployment whose default key provider is the broker.
- The broker's tenant reference is `tenant_id`, in canonical UUID form.
- One DEK per sandbox for its whole life, wrapped under the tenant's current
  intermediate key. Rotation rewraps the DEK rows; LUKS headers and stored
  snapshots are untouched. A fork gets its own DEK.
- A DEK row lives as long as any archive or snapshot that needs it. Key tables
  never delete by cascade.
- Grants today are minted per user and used per tenant. A sealed grant names
  one upstream user, and the broker checks that user. SPACE stores the grant
  on the sandbox it arrived with. Org-scoped operations, and sandboxes without
  a live grant, borrow the freshest live grant from any sandbox in the org. A
  tenant with no live grant cannot reach its key.
- SPACE authenticates to the key broker by workload identity plus tenant. No
  per-user grant is needed, so suspend, restore and rotation work with no user
  present.
- Revocation reaches running sandboxes: a watchdog stops them within the
  documented window.

### What goes away

`x-space-federated-org-id`, `x-space-federated-user-id`, the federated service
grant headers, `organizations`, `users`, `sessions`, the federated owner and
federated grant tables, the issuer columns and every `org_id` and `*_user_id`
owner column. The actor on audit records is the API key.

## Migration

Existing rows keep the value the credential manager sends the key broker today:
`upstream_org_id` for federated organizations and the organization's `id` for
local ones. Both are UUIDs in practice, so the broker sees the same tenant
reference and no intermediate key is reissued.

Wrapped keys are also bound to SPACE's own identifiers. Every wrapped volume
DEK is sealed with associated data of (`organizations.id`, sandbox ID), and
every `Encrypt` envelope with (`organizations.id`, user UUID, purpose). For a
federated organization `organizations.id` is not the tenant UUID. Before
`organizations` and `users` are dropped, existing keys either keep their
legacy organization and user UUIDs on the key rows, used only to rebuild the
associated data for old material, or are rewrapped under `tenant_id`. Before any existing row is given a `tenant_id`, a
read-only check confirms that every non-NULL `upstream_org_id` parses as a UUID
and that no two organizations produce the same value; `upstream_org_id` is
text with no format check and is unique only per issuer.

### Phase 1: tag sandboxes

1. Add nullable `tenant_id uuid` to `sandboxes` only.
2. Accept `x-tenant-id` at ingress on the ECW and native surfaces, with the
   nil fallback and nothing else. Every authenticated request carries its
   tenant.
3. Sandbox creates write the request's tenant. Forks and restores copy the
   parent's.
4. Nothing reads the column yet. The federated headers keep working unchanged.

### Phase 2: switch

1. Add `tenant_id` to the other owned tables, the same way.
2. Callers send `x-tenant-id` on every request; the nil-tenant count tells
   which ones still do not.
3. Make `tenant_id` NOT NULL where the table requires it.
4. Reads, scoping, quotas and rate limits move from `org_id` to `tenant_id`.
5. The key broker accepts workload identity plus tenant in place of the
   per-user service grant. This is a change on the broker side and gates
   removing the user header.
6. The credential manager sends the broker `tenant_id`. A dry-run tool unwraps
   every existing DEK through the new value first; a clean run gates the
   switch.

### Phase 3: remove

Delete the federated org, user and grant headers. Drop the `org_id` and
`*_user_id` columns, then `organizations`, `users`, `sessions` and the
federated tables. Until phase 2 is stable, the key path, the key tables and
`tenant_id` values do not change.

## Open questions

- Do template publication grants between tenants survive, or is a template
  only generic or owned by one tenant?
- Does a caller need to pass an end-user ID for audit, or is the API key
  enough?
- Which tenant do Computer users with no organization get once the nil tenant
  can no longer stand in for them?
- Do existing wrapped keys keep their legacy organization and user UUIDs for
  their associated data, or are they rewrapped under `tenant_id` before the
  drop?

## Not covered

- Per-caller sub-limits inside a tenant's quota.
- Encryption of SPACE's own Postgres fields under the customer key.
- Proving a tenant claim. SPACE does not, by design.
