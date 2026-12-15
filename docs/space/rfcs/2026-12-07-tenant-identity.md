# Tenant identity

**Status: proposal.** SPACE has one identity for the owner of work: the tenant.
The caller names it on every request with `x-tenant-id`, and SPACE trusts the
caller completely. This RFC fixes the end state that callers and SPACE rely
on, and the order in which the current organization, federated-owner and user
model moves onto it. It supersedes the owner tuple in the
[federated owner ingress](../../../crates/l40_api/federated/identity/resolver/src/ingress.rs)
for new callers. The [design](../design/tenant-identity.md) gives the change
by change plan.

## Decisions requested

1. **The caller is fully trusted.** Authenticating end users, deciding which
   tenant a request belongs to, and authorizing what that tenant may do are
   the caller's job. SPACE authenticates the API key and takes the tenant as
   sent. It runs no tenant checks of its own.
2. **One header.** `x-tenant-id` says which tenant a request is for. The
   federated org and user headers are removed, not aliased.
3. **The tenant ID is a UUID column, not a registry.** Every owned row stores
   `tenant_id uuid`. SPACE keeps no tenants table and no mapping. The few
   tenants with non-default settings have an optional row in
   `tenant_settings`; a tenant without one gets defaults.
4. **A missing tenant is the nil tenant.** A request without `x-tenant-id`
   runs as `00000000-0000-0000-0000-000000000000`.
5. **Organizations and users are deleted, not migrated.** Console and password
   login, the organization hierarchy, organization and user admin, and
   per-user scoping go away with them.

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
- It is a UUID in the 36-character hyphenated form, in any letter case. SPACE
  stores it as `uuid` and always writes it in canonical form (lowercase,
  hyphenated), on rows, in logs and on the wire to the key broker. Braced,
  `urn:uuid:` and unhyphenated spellings are refused, so every system keys the
  same tenant by the same string.
- The namespace is global, not per API key. Two callers that send the same
  tenant ID act for the same tenant, so one quota and one key cover every
  caller that serves it. Callers must therefore agree on one ID per customer:
  if Computer sends the Perplexity organization UUID and API platform sends
  its `api_org_id` for the same customer, SPACE sees two tenants.
- The value never changes for a tenant. For a tenant with a customer-managed
  key it is the tenant reference SPACE sends the key broker, and every wrapped
  key is bound to it. A different value for the same customer is a different
  tenant, and its data is unreadable under the first one's keys.

### Requests

| `x-tenant-id` | Result |
| --- | --- |
| A UUID | The request runs as that tenant |
| Missing | The request runs as the nil tenant |
| Not a UUID, empty or repeated | 400 |

- Any authenticated API key may send `x-tenant-id`. SPACE does not check which
  tenants a key may name, whether a tenant exists, or whether the request's
  end user belongs to it.
- The header is read only after key authentication, so an unauthenticated
  request is refused for its credential whatever the header says.
- A tenant ID SPACE has never seen is valid. Its first request creates its
  first rows, with default settings.
- Parsing the header as a UUID is input validation, not authorization: a value
  SPACE cannot store is refused, and nothing else is.

### Authentication and actor

- An API key authenticates by itself: SPACE looks up the key's hash and checks
  it is not revoked. The key row carries the key's kind (service or admin) and
  no organization, tenant or user. One key serves every tenant its caller
  serves.
- The actor on operations, audit records and logs is the API key ID. SPACE
  records no end-user ID. Queued operations store the key ID and run as the
  operation's tenant plus that key; no executor loads a user.
- Console and password login are removed, with `sessions` and the console
  branding settings. The admin API authenticates only through them today,
  gated on the caller's organization being `clusters.managing_org_id`. It
  moves to an admin kind of API key before they go, and `managing_org_id` is
  deleted.
- Admin routes that act for a tenant take its UUID. With no registry there is
  nothing to check it against, so an unknown UUID is accepted, the same as on
  the public surfaces.

### Trust

- SPACE trusts the caller's tenant claim and does not verify it. The trust is
  in the caller, not in the header value.
- The caller owns end-user authentication, the mapping from request to
  tenant, and every decision about what a tenant may do. SPACE adds no
  per-key tenant allowlist, no tenant ownership check and no per-user scope.
- The accepted cost: the API key stops being a tenant boundary. A buggy,
  leaked or compromised key can act as any tenant on the cluster. It can use
  that tenant's quota and capacity, and read, exec into or delete that
  tenant's sandboxes, not only the ones it created. Keys therefore stay few
  and server-side. Tenants with a customer-managed key get the same
  treatment; their control is at the key broker, where revoking the key stops
  their sandboxes.
- The audit log and request logs record the API key on every call, so misuse
  can be traced to a caller. Rows carry only `tenant_id`.

### Nil tenant

- Every request without `x-tenant-id` shares the nil tenant, including
  Computer users with no organization. That is no change for them: today
  Computer sends those users no owner headers, so they already share the
  service key's one organization and its quota, and Computer is what keeps
  them out of each other's sandboxes.
- It is a tag, not an isolation boundary: rate limits and customer-managed
  keys must not depend on it.
- SPACE counts requests that fall back to it, so callers that still need to
  send the header can be found. Once every known caller sends it, a missing
  header can become a 400 for all but an allowlist of keys.

### Scoping

- Reads, exec, data-plane and delete paths scope by the request's tenant
  against the row's `tenant_id`. That scoping is what keeps one tenant's
  traffic on its own rows; it is not a check on the caller.
- Tenants are flat. The organization hierarchy (`parent_id`) and an
  organization admin's reach into child organizations are removed.
- Every key that names a tenant sees all of that tenant's sandboxes. A
  per-user view inside a tenant is the caller's job.
- Idempotency is scoped by tenant: the same idempotency key sent for two
  tenants is two requests, never a replay of the other tenant's operation.
- A fork, restore or other child of an existing row takes the parent's
  tenant, not the request's. A request whose tenant differs from the parent's
  is counted and logged so a misrouted caller is visible.

### Storage

- `tenant_id uuid` is the owner column on every owned row: sandboxes,
  snapshots, archives, templates, template releases, node groups, warm pools,
  public operations, idempotency records, data-plane sessions and the key
  tables. API keys carry none.
- Rows that belong to no tenant, such as generic templates and the shared node
  groups, have `tenant_id` NULL. A check constraint on each table says which
  rows may be NULL.
- `tenant_id` is written at insert. A trigger refuses any later change, except
  moving a row off the nil tenant once, so rows created before their caller
  sent the header can be settled.
- Child rows copy the tenant from their parent row, never from the request.
  Forks, restores, snapshots, archives and template releases inherit it.
- A snapshot or archive records the object storage URI it was written under,
  so a tenant's storage setting can change without breaking reads of older
  material.

### Tenant settings

Most tenants have none. The few that do are described without a registry:

- **`tenant_settings`**, one optional row per tenant, keyed by `tenant_id`:
  whether customer-managed keys are on, the snapshot base object storage URI,
  and custom quota limits. A tenant with no row gets defaults. A row is
  created only to change a default; it never gates whether a tenant may make
  requests.
- **Dedicated capacity** is a node group row with that `tenant_id`.

### Workloads keyed by tenant

Each of these keys on `tenant_id` in the end state. The table gives what it
keys on today and whether keying it on a trusted, caller-supplied tenant works.

| Workload | Today | On `tenant_id` | Works? |
| --- | --- | --- | --- |
| Billing and usage | SPACE does no metering. Callers bill on their own IDs. API platform bills on `api_org_id`, a random UUID. | Usage SPACE reports carries `tenant_id`. The caller maps it to its billing account. | Yes. Both known callers already hold a UUID per billed customer. SPACE never needs to know about billing accounts. |
| Request-rate limits | One cluster-wide bucket per endpoint, checked before auth (#2987, closed). Nothing per customer. | A per-tenant bucket, keyed by `x-tenant-id`. | Yes, if the check moves after key auth: the header is trusted only on an authenticated request. The nil tenant is one shared bucket, so untagged traffic needs its own limit or an exemption. |
| Sandbox quotas | Live sandboxes counted per `org_id`, plus a per-user share keyed by user (`public_operations::quota`). Per-org overrides in `native_sandbox_limits`. | Count by `sandboxes.tenant_id`. Custom limits come from `tenant_settings`. | Yes, after an index on live rows by `tenant_id`. Until callers send the header, org-keyed counting stays, or every untagged request shares one nil-tenant quota. The per-user share has no tenant equivalent; a caller that wants it enforces it itself. |
| Dedicated node groups | `node_groups` row with a dedicated `org_id`. Placement admits a template only onto its org's group. | A `tenant_id` on the node group row. Placement matches it against the sandbox's `tenant_id`. | Yes. Under full trust, any key that sends a tenant gets that tenant's dedicated capacity. That matches the trust model, and it is the caller's responsibility. |
| BYOK and credential encryption | Keys stored by `org_id`, on/off in `organizations.byok_enabled`. The broker name is `COALESCE(upstream_org_id, organizations.id)`, plus a per-user sealed grant. Wrapped DEKs bind `organizations.id` in their AAD. | Key tables keyed by `tenant_id`, on/off in `tenant_settings`. The broker name is `tenant_id`. SPACE authenticates as a workload, with no grant. | Partly. The broker name carries over unchanged only if the caller's tenant UUID equals `upstream_org_id`. Two things are still needed: the broker must accept workload identity, and existing AAD must be handled before the drop (see Customer-managed keys). |
| Template ownership | `templates.org_id` | `templates.tenant_id` | Yes. Same shape as sandboxes. Until it moves, a private template is visible to every tenant served by the same key's organization. |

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
  on the sandbox it arrived with, and accepts it only if the sandbox's owner
  user and organization match the grant's upstream issuer, organization and
  subject. Org-scoped operations, and sandboxes without a live grant, borrow
  the freshest live grant from any sandbox in the org. A tenant with no live
  grant cannot reach its key.
- Grants survive the organization and user drop without waiting on the
  broker: the owner match is dropped under full trust, the grant stays keyed
  by sandbox, and the borrow selects by `tenant_id`.
- In the end state SPACE authenticates to the key broker by workload identity
  plus tenant. No per-user grant is needed, so suspend, restore and rotation
  work with no user present. That is a broker-side change and is what retires
  the grant headers.
- Revocation reaches running sandboxes: a watchdog stops them within the
  documented window.

### Observability

- The tenant is recorded on the request's tracing span and in request logs.
- It is never a metric tag. Tenant IDs are unbounded, so per-tenant numbers
  come from logs or from SPACE's own tables, not from metrics.

### What changes for callers

- List responses lose the owner's email and upstream organization and subject
  IDs. Operation responses lose `actor_email`, and API key lists lose the
  creator's email. The key ID takes the actor's place where one is shown.
- A request for a row in another tenant gets the same not-found answer as a
  request for a row that does not exist.

### What goes away

`x-space-federated-org-id`, `x-space-federated-user-id`, the federated service
grant headers, `organizations`, `users`, `sessions`, console and password
login, organization and user admin routes, the organization hierarchy,
`clusters.managing_org_id`, the
federated owner and federated grant tables, the issuer columns and every
`org_id` and `*_user_id` owner column.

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

The design numbers these as four phases; the RFC only fixes their order.

### Phase 1: tag sandboxes

1. Add nullable `tenant_id uuid` to `sandboxes` only.
2. Accept `x-tenant-id` at ingress on the ECW and native surfaces, with the
   nil fallback and nothing else. Every authenticated request carries its
   tenant. Console sessions and admin create-on-behalf write the nil tenant.
3. Sandbox creates write the request's tenant. Forks and restores copy the
   parent's. Native creates carry the tenant in the queued operation payload,
   behind a flag that is turned on only once every executor reads the field.
4. A create's idempotency fingerprint includes its tenant when it is not nil,
   so one idempotency key reused across tenants is a conflict, not a replay.
5. Nothing reads the column yet. The federated headers keep working unchanged.

### Phase 2: tag everything else

1. Add `tenant_id` to the other owned tables, the same way, and create
   `tenant_settings`.
2. Callers send `x-tenant-id` on every request; the nil-tenant count tells
   which ones still do not.

### Phase 3: switch

1. Settle NULL and nil rows from the row's organization, then make
   `tenant_id` NOT NULL where the table requires it, and add the indexes
   readers need.
2. Reads, scoping, idempotency, quotas, settings and rate limits move from
   `org_id` and the organization's columns to `tenant_id` and
   `tenant_settings`.
3. Executors and controllers run as tenant plus API key, not as a user.
4. The credential manager sends the broker `tenant_id`. A dry-run tool unwraps
   every existing DEK through the new value first; a clean run gates the
   switch.
5. The key broker accepts workload identity plus tenant in place of the
   per-user service grant. This is a change on the broker side and gates
   removing the grant headers.

### Phase 4: remove

Delete the federated org, user and grant headers, console login and the
organization and user admin routes. Drop the `org_id` and `*_user_id`
columns, then `organizations`, `users`, `sessions` and the federated tables.
Until phase 3 is stable, the key path, the key tables and `tenant_id` values do
not change.

## Open questions

- Which ID do Computer and API platform send for a customer both serve: the
  Perplexity organization UUID, `api_org_id`, or a namespaced UUID derived
  from either?
- Should Computer users with no organization stay on the nil tenant, or get a
  per-user tenant (for example a v5 UUID over the user ID) so SPACE can count
  them apart?
- Do existing wrapped keys keep their legacy organization and user UUIDs for
  their associated data, or are they rewrapped under `tenant_id` before the
  drop?
- Does the trigger keep its one move off the nil tenant, or is `tenant_id`
  fixed at insert with no exception?

## Not covered

- Per-caller sub-limits inside a tenant's quota.
- Offboarding a tenant. With no registry, deleting a tenant's data is a scan of
  every table by `tenant_id`, which the phase 3 indexes make possible but this
  RFC does not specify.
- Encryption of SPACE's own Postgres fields under the customer key.
- Proving a tenant claim. SPACE does not, by design.
